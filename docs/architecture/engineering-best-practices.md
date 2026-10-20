# Engineering best practices

Cross-cutting engineering rules for this repo. Each section below is one
practice; new practices get their own section as they are adopted. These are
review-time rules: /code-review and /doc-review passes check changed code and
docs against this document.

---

## Surface parity

**Rule:** CLI and MCP are two first-class, co-equal logical surfaces for this
service; the MCP surface is served over two transports (stdio and Streamable
HTTP). Every capability the service exposes must present the identical
method/tool signature across both surfaces — no surface-specific shortcuts, no
extra fields on one surface, no divergent semantics.

Concretely:

- A capability lands on all surfaces in the same change, with the same
  parameter set, defaults, validation rules, and error wording conventions.
- Response payloads are shared structs, byte-identical across both surfaces
  (e.g. the `*core.Page` envelope returned by query on every surface).
- Surface bindings only parse arguments and render results; all behavior
  lives in one core implementation. A surface binding is the wrong place for
  logic — the bindings parse, the core executes. A binding may read the
  caller's input (a file or standard input) and stream it into core's
  accumulator (`core.TopicValueInput`), which computes every fact about it,
  so both surfaces judge the same bytes the same way; it does not hold a
  whole large input. Shared core enforces raw-byte and supplied-item bounds
  before deduplication; it validates every item even after discarding input
  beyond either bound. Review byte-before-count-before-size/embedding
  precedence, including duplicates, no-ops, missing targets and combined CLI
  inputs, against [Topic input](../reference/surfaces.md#topic-input).
  The binding reports an unreadable file with one fixed text that
  names only the flag, never the path or any content
  ([topics.md §7](topics.md#7-the-cli-binding)).
- Deliberate exceptions (e.g. `recall secrets check-exposure` being
  CLI-only because it reads the secrets file) must be documented with
  rationale in [docs/reference/surfaces.md](../reference/surfaces.md), not
  left implicit.
- Topic operations show the rule in two places. One description per
  operation, defined once in core (`internal/core/topics_describe.go`), is
  both the MCP tool description and the CLI command's long help. A Topic
  error from tier 2 down is one catalogue text that renders bare on MCP
  (no tool-name prefix, no request id) and as `recall: <text>` on the CLI.
  The tier-1 texts (parse and schema) belong to each binding and are the
  one permitted difference; the paged reads' `k` and `max_total` beyond 64 bits
  are the example (a flag-parse text on the CLI, a schema text on MCP). Every
  Topic tool's success text is `core.EncodeTopicResult`'s bytes, equal to the
  CLI's `--json` minus its newline, and its structured content is those same
  bytes, never a re-marshalled value. The poster tools' privacy sentence is shared
  the same way (`core.PosterNotPrivateSentence`).

This generalizes the SR-7.1 principle documented in
[docs/reference/surfaces.md](../reference/surfaces.md): CLI and MCP share one
core implementation — every operation executes through one core package, and
the bindings only parse args and render results. The MCP surface's stdio and
HTTP transports are not secondary access paths; both expose every registered
tool (the canonical `toolNames` collection in `internal/mcp`) through that
same core package. `mcp.Tools()` is the one source of the advertised tool
descriptors: serve registers exactly those, and the `recall mcp-stdio` bridge
advertises the same list from its own binary without asking serve, so the two
`tools/list` answers are identical for one build and the bridge can answer
while serve is down. The bridge forwards `tools/call` by name and never
rejects a tool name itself; serve stays the authority on tool names and
arguments. The bridge answers a call itself only for reasons that have
nothing to do with which tool it names: serve is unreachable (the unavailable
error), or the request it would forward exceeds serve's request size limit
(the oversized-call refusal, with serve's limit and message). The bridge
refuses before forwarding, although serve's own refusal would reach its SDK
client as a call error: no body over the limit is sent upstream, an
oversized first call never dials serve, and the caller gets an ordinary tool
error, labelled per protocol revision like any other.

Serve owns its request size check: it reads and checks each body before the
go-sdk's Streamable HTTP handler sees it, and the SDK's own body limit stays
disabled. The SDK's check answers with a plain-text 413 that an MCP client
surfaces as a bare transport failure; serve's answers with a JSON-RPC error
that names the limit. Do not re-enable the SDK limit. Serve's error echoes the
request's JSON-RPC `id` when it can read one unambiguously from the bytes it
has read, and is `null` otherwise (always for a body declared over the limit
with `Expect: 100-continue`, which serve refuses unread so the client does
get the 413). The echo matters: a go-sdk client drops an error with a `null`
`id`, reports a bare `Request Entity Too Large` and closes the session, but
matches an echoed one to its call, shows the message and keeps the session.
Serve and the bridge read the limit and the message from `internal/mcp`, so
they cannot drift. The caller-facing figure and message are in
[docs/reference/surfaces.md](../reference/surfaces.md#mcp-tools) (the
Streamable HTTP **Request size limit**).

Under MCP revision 2026-07-28 the bridge labels each tool result
`resultType: "complete"` itself, because go-sdk v1.8.0 sets `resultType` only
inside its own tool dispatch, which the forwarding middleware bypasses (go-sdk
issue #1225). Keep the label until an SDK release sets it on forwarded
results. What the bridge returns under each protocol revision (its
**Protocol revisions** part) and its availability posture (it never exits
because serve is unreachable) are in
[docs/reference/surfaces.md](../reference/surfaces.md#recall-mcp-stdio).

### Recorded deviation: query `intent` requiredness

The `intent` query parameter is present on both surfaces with identical
semantics (diagnostics-only, whitespace-trimmed, stored in `query_log.intent`,
no ranking effect, cursor-exclusive), but its **requiredness deliberately
differs**: `intent` is **required on fresh MCP `recall_query` calls** and
**optional on the CLI**.

Rationale: only the MCP surface has a machine-read parameter schema that an agent
reliably fills, so requiring `intent` there captures the underlying
natural-language question without depending on a human to supply it. The CLI is
driven by callers (humans, scripts) for whom a hard requirement would be
friction with no reliable capture guarantee, so `intent` stays optional there.

This is the one sanctioned per-surface signature difference for `intent`; the
per-surface requiredness, the cursor-exclusivity behavior, and the MCP
breaking-change callout are documented in
[docs/reference/surfaces.md](../reference/surfaces.md#recall_query).

### Recorded deviation: caller declaration

A caller declares its poster ID (a placeholder such as `work:U0EXAMPLE01`)
with the same meaning on both surfaces — a claim read only by core's access
gate — but the **carrier deliberately differs**. On the CLI it is a pair of
mutually exclusive global flags, `--principal <id>` and `--principal-env
<VAR>`. On MCP it is a transport-level request header
(`mcp.PrincipalHeader`), set by the `recall mcp-stdio` bridge from those same
flags or by a direct Streamable HTTP client. It is **never a tool argument or
a tool-schema property**.

Rationale: the model driving an MCP session must never see or set its own
identity. Whoever launches the bridge or owns the HTTP client declares the
caller; the tool calls the model composes cannot carry, change or read it.

Invariants an engineer must preserve:

- Identity is read **per request**, only from the header carried by that
  request, and is never cached on the session or the server.
- An absent or empty header, or an unset or empty named variable (or an
  empty `--principal` value), means **no declaration**.
- There is **no built-in variable name** and no implicit caller from the
  environment: `--principal-env` reads only the variable the caller names.
- The flags are environment, not query parameters: they never join a
  cursor-exclusivity offender list.
- `recall serve`, `recall supervise`, `recall secrets` and the hidden
  `recall install` group (each group and every subcommand) reject both flags
  (`rejectsCallerFlagsAnnotation`).
- `recall install` and its subcommands also carry
  `invocationLogExemptAnnotation` (`cmd/recall/main.go`): their argument
  rejections are never written to the invocation log, so no install path
  opens the state database.
- `invocation_log` redacts every `--principal` value, in both the
  `--principal=<v>` and `--principal <v>` forms, and keeps `--principal-env`
  variable names as given.
  - A CLI rejection that names an unknown root command, or an unknown
    subcommand under any recognized group, records argv only up to and
    including that name, the one cobra rejects: where its resolver stopped,
    or, for a runnable group with no flag error, pflag's first positional
    (a `--` before it is kept); the redaction above applies unchanged to
    what is kept. `recall --principal work:U0EXAMPLE01
    topik add "Example Person" "likes tea"` records `--principal`, the
    redaction placeholder and `topik`. The row's error text carries nothing
    typed after the name either: it is the printed message, except that
    when cobra reported a flag error it is the fixed form `unknown command
    "<name>" for "<command path>"`, while stderr still shows pflag's
    message. A known leaf's extra argument (`recall status extra`) is not
    an unknown name, and every other CLI rejection records its full argv
    and printed message. One function, `rejectionRowInput`
    (`cmd/recall/principal.go`), derives both columns from parse data,
    never from error prose.
  - **The Topic keep-rule.** A rejection of any command under `recall
    topic` is recorded by a separate rule, called from inside
    `rejectionRowInput` ahead of the unknown-name reading, which never
    applies under `topic`. The row keeps only recall's own names: the
    command path, the names of flags the command or the root defines
    (wherever a flag can stand), and `--`. Every other token becomes
    `core.CallerPlaceholder`: positionals, every flag value (`--name=value`
    keeps `--name=` and the placeholder), every token after `--`, an
    undefined flag's value-position token, and any token the parse
    cannot read as a name. An undefined flag never swallows a following
    `--`. `--principal` and `--principal-env` values are therefore
    placeholders too, the redaction above subsumed. An unrecognized
    subcommand under `topic` records `topic`, one placeholder and nothing
    after it, as the unknown-name rule cuts after an unknown name. The
    error text is the printed fixed tier-1 text, never an argv token
    (see [topics.md §7](topics.md#7-the-cli-binding)). Only tier-1 Topic
    rejections write a row: an invalid `topics.yaml`, an invalid
    `RECALL_QUERY_LOG` and tiers 2 to 9 are unstamped and write none, and
    no command outside `topic` changes its row.
  - The MCP half of the same rule: an `mcp_dispatch` (unknown tool) row
    stores the attempted name as given and `{}`, whatever arguments the
    call carried. A call of `recall_topic_ad` with an argument object
    stores `recall_topic_ad` and `{}`. The dispatch middleware
    (`internal/mcp/middleware.go`) passes no argument bytes, and core's
    `buildInvocationLogRecord` stays the single point that turns empty raw
    input into `{}`. The error text and every caller-visible byte are
    unchanged. For every tool except the Topic tools, `mcp_schema` and
    `mcp_handler` rows still store the submitted arguments verbatim.
  - **The MCP Topic rule.** A rejection of a Topic tool
    (`recall_topic_usage`, `recall_topic_add`, `recall_topic_remove`,
    `recall_topic_delete`, `recall_topic_alias_add`, `recall_topic_alias_remove`,
    `recall_topic_merge`,
    and the four paged reads, search included) at the schema check writes an
    `mcp_schema` row that keeps the argument
    object's property names, in object order, and replaces every value
    with `core.CallerPlaceholder`; arguments that are not an object
    record the placeholder alone. The error text is the fixed schema text,
    which names a property and a violation class and never a value. A
    Topic tool writes no `mcp_handler` row at all, and as a registered
    name no `mcp_dispatch` row. Like the CLI keep-rule above, the row
    holds only recall's own names, never submitted text. Errors from
    tier 2 down write no row on either surface. See
    [topics.md §8](topics.md#8-the-mcp-binding).
  - The full column contract is the operator guide's
    [evidence contract](../operator/setup.md#the-invocation-log--evidence-contract).
- Serve never logs or records a request header.
- Every client that sends the header (the bridge, and check-exposure's
  admin `recall_status` call) is built by `newPrincipalClient`
  (`cmd/recall/mcpstdio.go`): it follows no redirect (`refuseRedirect`), and
  it adds the header only to requests whose host equals the configured
  endpoint's host:port. The declaration may be the admin secret, so it never
  leaves that endpoint.
- The declaration travels only as `core.CallerDeclaration`, which never
  renders its value. Wherever `fmt` can call its methods (`%v`, `%+v`,
  `%#v`, `%s`, `%q` and the rest) it prints the placeholder
  `core.CallerPlaceholder` (`[redacted]`); JSON and text marshalling always give the
  placeholder; a reflective print of an unexported field holding one
  shows only an address, because the claim sits behind a pointer. Keep
  the claim behind that pointer. It is never part of a cursor or a
  `query_log` or `topic_query_log` input. (A Topic cursor holds the owner's
  own identity or an
  admin marker flag, never the declaration or the admin secret; see
  [topics.md §17](topics.md#17-reads-and-topic-cursors).) A secret declaration is supplied only through the
  named-variable form, never on argv.

The caller-facing statement of the flags, the header and their semantics is
in [docs/reference/surfaces.md](../reference/surfaces.md).

### Guidance parity: query-shape advice lives in FOUR places

Parity applies to agent-facing *guidance text*, not just signatures. The
query-shape/mode advice (when to use browse vs. lexical vs. hybrid, good/bad
example pairs, "match the mode to the question") is duplicated across four
locations that must be kept consistent:

1. `.claude/skills/eval-planner/SKILL.md` — the eval planner's skill
   instructions.
2. [docs/reference/surfaces.md](../reference/surfaces.md) — the CLI
   `recall query` section.
3. The CLI `--help` long text in `cmd/recall/query.go`.
4. The MCP tool description (`queryToolDescription`) in
   `internal/mcp/server.go`.

**Failure mode this note prevents (observed 2026-09-20):** after rebalancing
the guidance, only `surfaces.md` was slated for the fix — but the live eval
planner never reads `surfaces.md`. Its own skill instructions tell it to learn
the CLI surface *only* from `recall query --help`, so the stale one-sided
wording in `query.go` would have kept steering it, and a baseline eval re-run
would have measured the old guidance while everyone believed the fix had
landed. The edit "landed" in docs while the behavior-bearing copy stayed
stale.

**Rule:** whenever query-mode/type guidance changes — a new query type, a new
good/bad example, a changed mode recommendation — update all four locations in
the same change, and before considering the change complete, grep the repo for
the guidance's key phrases (e.g. the old recommendation's distinctive wording)
to confirm no stale copy remains.

---

## Dead & obsolete code

**Rule:** Remove it; don't comment it out or leave it "just in case." Version
control is the safety net.

- No commented-out code blocks, unused functions/variables/imports, or old
  implementations left behind after a refactor.
- No debugging artifacts: stray `fmt.Println`/`log.Printf` debug lines, dead
  build tags, orphaned TODO comments.

---

## Error handling

**Rule:** Errors are a first-class concern. Check every error; make messages
actionable.

- Never discard an error with `_` unless the impossibility is obvious at the
  call site; if genuinely ignorable, say why in a comment.
- Wrap with context when crossing a package boundary
  (`fmt.Errorf("loading model config: %w", err)`) so failures name the
  operation, not just the syscall.
- Resource cleanup via `defer` immediately after acquisition (files,
  connections, locks, test servers).
- Error messages tell the operator what went wrong and what to do about it
  (the Makefile's "fail fast naming the missing backend" is the house style —
  keep it).
- Identity and secret errors are the exception to echoing what went wrong.
  The caller refusals (`caller identity missing`, `caller not recognized`)
  are fixed texts, and the secrets-file errors name only the path, the
  problem and a line number. None echoes a declared value, a secret, its
  length or file content, and none says whether a
  declaration resembled the admin secret. They stay actionable through
  `status` (`admin_secret.state`) and the operator docs. The never-exposed
  test (`test/acceptance/secrets_never_exposed_test.go`) enforces this: it
  sweeps every CLI stdout and stderr, MCP tool result, runner error, serve
  output, serve's argv and environment, the stdio bridge's argv and stderr
  (including a bridge whose upstream is unreachable) and that unreachable
  bridge's raw stdout with its unavailable tool error, every file under the state
  directory, every `query_log`, `query_results`, `topic_query_log` and
  `invocation_log` column,
  and the supervisor's and its children's output, logs, argv and
  environment. Add any new place a value could surface to that sweep.
- Topic errors are fixed texts from one catalogue in core
  (`internal/core/topics_errors.go`), one per call at the earliest tier.
  `accepted caller identity required` is the one caller-identity
  refusal, byte-identical whatever was declared (nothing, an unknown
  poster ID, a wrong admin secret) and in every deployment state;
  `admin caller required` answers any non-admin that supplies `owner`,
  whatever its value, calls `owners` or presents an admin-marked cursor; every
  unusable Topic cursor gets the one text `cursor: not valid for this call;
  re-issue the call without a cursor`, which names no cause and so cannot say
  whether another owner exists; an admin call naming no owner gets `owner
  required: name the bot whose Topics this admin call acts on`; and a
  malformed `owner` gets `owner: not a well-formed caller identity`,
  which never echoes the value. No Topic error text at any tier carries
  submitted text (owner, key, alias, value, query, cursor or the
  declaration), and store errors are dropped at the core boundary, not
  wrapped into them. See [topics.md §3](topics.md#3-errors-and-tiers).
- Recover panics only on the resident process's per-request path: the MCP
  tool handlers and rejection recorder (`internal/mcp/recover.go`) and the
  availability probe goroutines (`internal/availability/probes.go`, plus
  `ProbeSupervisor` in `internal/availability/supervisor_reader.go`), which
  also run in the one-shot CLI commands. A recovered panic is contained to
  its own request (a tool handler returns an `isError` result, never a Go
  error; a recorder panic is dropped; a probe reports its dependency down), is
  logged once with its stack, and never exposes panic detail to the caller.
  New MCP tools inherit recovery from the registration loop. A handler's
  `recover` does not reach goroutines it spawns, so any goroutine on the
  request path that runs code that can panic must recover for itself. The
  `Status` fan-out goroutines deliberately have none: every dependency call
  they make runs inside a recovering probe goroutine.
- The Topic block of status (`internal/core/status_topics.go`) is one such
  goroutine: its classification and store read run in one probe under the
  per-probe deadline and recover for themselves. A recovered panic, a failed
  read and an overrun all omit the block and never fail the status. See
  [topics.md §18](topics.md#18-status-figures).
- A staged Topic write's lease-renewal routine (`internal/core/topics_staged.go`)
  is such a goroutine and recovers for itself. A recovered panic is not logged
  and its value is dropped (SR-13.2); the routine cancels the call's context,
  and the call fails with the tier-2 database-unavailable error and abandons
  its stage. A failed renewal does the same.
- The one exception off the request path is serve's per-instance connector
  cycle loop (`internal/serve/connectors.go`). A recovered panic is logged
  once with its stack; the instance's connector and runner are rebuilt after
  one `cycle_interval`; the scheduler writes no health; other instances are
  unaffected. See
  [Connectors in serve](ingester.md#1j-connectors-in-serve).
- Everything else crashes by design: startup and model-config checks, runtime
  open, other ingest and background workers, the upgrade engine and orphan
  cleanup, the serve host and the transport shutdown watcher. Do not add
  `recover` there: a panic
  in those paths is a process-level fault, and crashing is the intended
  posture. The Topic clean-up worker (`internal/worker/topic_cleanup.go`) is
  one of those background workers: its clean-up loop and its expired-lease
  sweep recover nothing. A batch or sweep that returns an error is not a
  panic: it is logged once per streak with fixed text and retried, and stops
  nothing ([topics.md §20](topics.md#20-clean-up-and-the-expired-lease-sweep)).
  The Topic embed worker (`internal/worker/topic_embed.go`) also recovers
  nothing, including in its independent phase-check goroutine and joined
  backlog admission monitor: a panic is a process fault. Its deferred gate
  completion still releases admission on unwinding. Returned selection or write errors are
  logged as fixed classes and retried, as are returned phase-check errors;
  backend errors are classified without
  logging their text ([Topic embed worker](topics.md#the-topic-embed-worker)).
  The Topic vector-pass worker (`internal/worker/topic_passes.go`), the Topic
  counterpart of orphan cleanup, also recovers nothing. Returned read or
  batch errors are retried with fixed count-only classes, once per failure
  streak; cancellation logs no failure
  ([Vector passes](topics.md#vector-pass-store-apis)).
  Topic model reconciliation is a synchronous startup check, before Topic
  clean-up, its sweep, vector passes, embedding or the upgrade engine starts:
  a returned error fails startup, and a panic is not recovered. Without a resolved embedder it reads
  and writes nothing
  ([topics.md, The current Topic model](topics.md#the-current-topic-model)).
  The one overlap is the ingest availability gate: every ingest
  `Emit` runs the `Status` probe fan-out (via `IngestRefusalReason`, which
  skips the supervisor read), so probe recovery covers that call too. After a recovered probe panic, ingest proceeds, exactly as
  after a probe read error or timeout — the gate refuses only on a successful
  read of an upgrade in progress. A panic in ingest's own code still crashes.
- The supervisor (`recall supervise`, `internal/supervise`) also crashes by
  design: its run loop, heartbeat, readiness and log-cap goroutines, and the
  `stop` and `restart` commands recover nothing. Its children run in their own
  process groups with output to their own log files, so a supervisor crash
  leaves them running and the next `recall supervise run` adopts them (see
  [the supervisor architecture](supervisor.md#12-failure-posture)). Expected
  failures are not panics: a state or log write failure is logged and never
  stops supervision.

---

## Testing

**Rule:** Keep the suite's line count low while keeping coverage meaningful.
Coverage comes from cases, not from test count. Full conventions live in
[docs/guides/test-writing-guide.md](../guides/test-writing-guide.md) and the
review checklist in [docs/guides/test-review-guide.md](../guides/test-review-guide.md).

- Test behavior, not implementation — assert on outputs and observable state,
  not on which internal calls were made.
- 3+ tests differing only in inputs → one table-driven test with descriptive
  case names.
- Prefer real dependencies over mocks: use the `testkit` harnesses, real
  filesystem state and the testkit fake sidecars. A test needing heavy
  mocking is usually testing at the wrong level — move it up to an
  acceptance test.
- Untagged tests never reach a live sidecar: every test environment pins
  both sidecar endpoints to a closed loopback port, and a test that wants a
  sidecar points it at a fake (the rule and its helpers are in the
  [test writing guide](../guides/test-writing-guide.md#where-tests-live)).
- No meta-tests: don't test fixtures or helpers; real tests validate them.
  (Exception: `testkit` harness code complex enough to have its own bugs may
  keep its existing `_test.go` coverage.)
- Before adding a test file, search for an existing file covering the same
  area and extend it.

---

## Formatting

**Rule:** All committed Go code must be gofmt-clean **repo-wide** at all times.
A formatting check must never be scoped to the files a single change touched:
diff-scoped checks cannot see repo-wide drift, since a file left unformatted
outside the current diff is invisible to a check that only looks at that diff.

Enforcement — two independent mechanisms, both reading the same `gofmt -l .`
signal (combined stdout+stderr and exit status) over the whole tree. A Go
file that does not parse fails both: gofmt reports it as a parse error on
stderr with a non-zero exit, not as a listed file, so a stdout-only check
would pass it.

- A repo-wide gofmt test runs on every untagged `go test ./...`, so the
  standard verification command (`go build ./... && go vet ./... && go test
  ./...`) reports formatting drift. `go vet` does not check formatting, so this
  test is what closes that gap. Caveat: Go's test cache can serve a stale
  `(cached)` PASS — the gofmt subprocess's file reads are invisible to the
  cache, so drift in a file the testkit package doesn't compile does not
  invalidate a cached result. Fresh checkouts, CI, and `-count=1` runs catch
  the drift; `make fmt-check` below is the always-fresh authoritative gate.
- The standalone `make fmt-check` target runs `gofmt -l .` repo-wide and
  fails non-zero if gofmt lists any file (naming the offending files) or
  itself fails — a file that does not parse, or gofmt missing from PATH
  (printing gofmt's errors). It is read-only (never `gofmt -w`):
  the fix is a deliberate `gofmt -w .`, not a silent in-place rewrite mid-
  verification.

---

## Host neutrality

**Rule:** Nothing in recall is specific to any bot host. No tracked file
contains a code path, config read, state read, environment-variable name,
naming rule, key-derivation rule, default, flag, example or assumption specific
to a bot host. This covers source, tests, fixtures, testdata, generated files,
defaults, flags, docs and doc examples, shipped config and committed eval
results. No tracked file and no commit message names a bot host, even in a
disclaimer, a comparison or a negative statement.

recall reads only these inputs:

- its state directory;
- its own config file, `model_config.yaml`, in the state directory;
- the Topic caps file, `topics.yaml`, in the state directory;
- the environment variables documented in
  [docs/operator/setup.md](../operator/setup.md);
- files an operator names in those variables (the fake-tier concept table);
- the supervisor's config file, `supervisor.yaml`, in
  `$XDG_CONFIG_HOME/recall/` (or `~/.config/recall/`);
- its secrets file, `secrets.env`, in the same directory or at the path
  named by `RECALL_SECRETS_FILE` (see [Secrets](#secrets));
- paths an operator names in `supervisor.yaml` (the sidecar binaries, the
  model directories and the directories named by `embedder.runtime_lib_dir`
  and `chunker.runtime_lib_dir`, whose entries the config loader lists);
- the supervisor control directory, `$XDG_STATE_HOME/recall/supervisor` (or
  `~/.local/state/recall/supervisor`);
- `/proc` (`/proc/<pid>/stat`, `/proc/<pid>/fd` links, `/proc/net/tcp` and
  `/proc/net/tcp6`), to check a child's start identity and which process
  owns a port.

It reads no other program's files, directories or environment variables.

Enforcement:

- `TestREQ0_HostNeutralityRepoWide` (`testkit/host_neutrality_lint_test.go`)
  runs in every untagged `go test ./...`. It searches every tracked file
  (binaries included, nothing excluded) and every commit message reachable
  from HEAD with the pattern list in the enforcement test, case-insensitively,
  and fails naming each offending file and line, or commit and message line.
  It never skips: missing git, a root outside a git work tree, or an empty
  tracked-file list is a failure.
- The pattern list is a floor. Patterns may be added; none is ever dropped or
  narrowed.
- There is no exclusion, allowlist or escape mechanism, and none is ever
  added. A chance match (inside a hash, a generated ID or `go.sum`) is fixed
  by regenerating or rewording the content, or by choosing another module
  version. A matching commit message is reworded before it reaches `main`.

Review floor: the pattern list catches names, not behaviour. Reviewers reject
host-specific behaviour that dodges the pattern list, for example:

- reading another program's state directory;
- keying on another program's environment variables;
- copying another program's naming or key-derivation rules.

Tracked files use placeholder IDs only, for example the instance `work`, the
poster ID `work:U0EXAMPLE01` and the conversation ID `C0EXAMPLE01`.

---

## Secrets

**Rule:** every secret value lives in one recall-only file and never
leaves it: not on argv, not in a log, a row, status, an error, an MCP
config, a doc, a ticket or the repo. Code: `internal/config/secrets.go`.
Operator steps: [setup.md](../operator/setup.md).

**Location.** `$XDG_CONFIG_HOME/recall/secrets.env` (default
`~/.config/recall/secrets.env`), or the path in `RECALL_SECRETS_FILE`
when set and non-empty. Both variables name a path, never a secret;
the supervisor passes both to serve and never opens the file
([supervisor.md §10](supervisor.md#10-least-privilege)).

**Readers.** In a connector deployment: `recall serve` at start (the
admin secret; a change takes effect at the next start) and again at
every authentication of a Slack connector instance, which reads its
`token_key` from the file as it is then, with every load check (see
[ingester.md §1k](ingester.md#1k-the-slack-connector)), and `recall query`,
`recall annotate`, `recall status`, and the membership reads
`recall poster conversations` and `recall conversation members` on every
invocation, as does every `recall topic` command, after its read-only
deployment resolution and before it classifies the caller. Under a
deployment config error the same CLI commands still read it (serve
refuses to start then). A rejected or insecure secret writes its one
fixed line first on a Topic call's stderr, ahead of any refusal, and the
call otherwise proceeds with admin disabled. `recall poster list`,
`get` and `lookup` and `recall mcp-stdio` never read it. In open mode,
and before the deployment resolves, nothing reads it, so open-mode
output is unchanged. No other command reads it, with one documented
exception: the operator's
`recall secrets check-exposure` (CLI-only, never an MCP tool) reads the
whole file in any deployment, with the same load checks, to count where its
values appear. It only counts (`config.SecretMatcher`) and never renders a
value; its one use of a value outside the matcher is the admin secret as the
`X-Recall-Principal` header of its own loopback `recall_status` call. Code:
`cmd/recall/secrets.go`, `internal/exposure`; operator steps:
[setup.md — Secrets-exposure check](../operator/setup.md#secrets-exposure-check).

**Acceptance.** A missing file is not an error. Otherwise the checks
run in this order and the first failure rejects the whole file:
regular file (not followed through a link); owned by the running user;
no group or other permission bit; outside the state directory and every
git work tree; readable; every line blank, a `#` comment or `KEY=value`
with a valid key, no control characters, no repeated key. The error
names the path, the problem and, for a parse failure, the line number,
never file content. Unknown well-formed keys are ignored (connector
token keys are named in `connectors.yaml`).

**Admin secret** (key `admin_secret`). Status reports its state as
`admin_secret.state` (table line `admin secret: <state>`), never the
value:

| State | When |
|---|---|
| `absent` | no file, no key, or an empty value |
| `rejected` | the file failed acceptance |
| `insecure` | the value fails the strength rule |
| `present` | otherwise; the only state that enables admin |

`rejected` and `insecure` are not errors: the reader writes one line to
stderr naming the path and problem (never the value or its length) and
runs with admin disabled. Strength rule: at least 43 characters (32
random bytes, unpadded URL-safe base64), only URL-safe base64
characters, and not parseable as a poster ID, so it can never equal a
declared poster ID.

**Never exposed.** A loaded value renders as `[redacted]` in every
format; only three places read it (`config.Secret.Reveal`): the caller
comparison, the exposure check's status call, and serve's connector
token provider, which hands a connector instance's token to that
connector's client for its requests' `Authorization` header. A caller supplies it only
through a named environment variable (`--principal-env`), never argv.

**Tests** generate every secret at run time and never print one; see
[test-writing-guide.md — Repo-specific contracts](../guides/test-writing-guide.md#repo-specific-contracts).

---

## Test artifact & disk hygiene

**Rule:** Every artifact a test run or an Apiary run writes must have a named
owner that removes it, or must live in a single reused location that cannot
accumulate. Treat the development host's home filesystem as finite and shared
with other bots: test scratch that assumes a cleaner that isn't there fills
it and takes down unrelated work, and leaked temp dirs alone are enough to
fill it.

### The environment fact this section exists for

`os.TempDir()` / `$TMPDIR` need **not** resolve to a reboot-cleared tmpfs. On
a development host it may resolve onto the **home filesystem** (`/tmp` itself
may be a directory there) with **no reaper** — nothing ever deletes what lands
there. Any code or habit that assumes "$TMPDIR is reaped by the OS" leaks on
such a host until the disk is full.

### Temp dirs in test code

- **Never assume `$TMPDIR` is reaped.** It may not be (see above).
- **Every `os.MkdirTemp` must have an owner that removes it** — `t.Cleanup`,
  a package `TestMain` that removes after `m.Run()`, or a `defer`. A
  per-invocation random dir with no remover is a leak, full stop.
- **Every test process gets a private, reaped temp dir (`testkit/proctmp`).**
  An owner runs only if the process lives to run it: a `go test -timeout`
  panic exits without running `t.Cleanup`, `t.TempDir` removal, a `defer` or
  `TestMain`'s removal, and a kill or a reboot ends the process outright. Its
  `Test<Name><random>` and `os.MkdirTemp` dirs would stay in `$TMPDIR` for
  good. So when `proctmp` initializes (before `TestMain` and any test), it
  claims an instance `<base>/recall-tmp/proc-<random>/` for the process,
  where `<base>` is the temp dir the process started with (`proctmp.Base()`).
  The process owns it through `LOCK_EX` on the sibling
  `proc-<random>.lock`, held until it exits, and `TMPDIR` (and `GOTMPDIR`,
  only when already set) points at it, so `t.TempDir`,
  `os.MkdirTemp("", ...)` and every child that inherits the environment
  write inside it. `proctmp` then reaps every instance in
  `<base>/recall-tmp` whose lock it can take without blocking (its owner has
  exited): whatever a dead process left is removed by the next recall test
  process to start. A process that exits normally has removed its own temp
  dirs; its empty instance and lock file stay until that next process. A
  test binary started with another process's instance as `TMPDIR` (a
  re-executed child) claims a sibling instance in the same `recall-tmp`,
  not a nested one. If the claim fails, the process prints one `proctmp:`
  line to stderr and runs on with `TMPDIR` unchanged; its temp dirs are then
  not reaped if it dies. Temp paths are up to 27 bytes longer than under
  the bare `$TMPDIR`, which matters for a unix socket (at most 107 bytes of
  path): a test that binds one in a temp dir keeps that dir's path short
  (`prepareShortStateDir` in `test/acceptance/mcp_stale_socket_test.go`).
- **Every test package links `proctmp`, and only test code does.** `testkit`
  imports it, which covers every test package that imports `testkit`. A
  test package that does not import `testkit` blank-imports
  `github.com/gabemahoney/recall/testkit/proctmp` from an untagged
  `_test.go` file. `TestProctmp_EveryTestPackageLinksIt`
  (`testkit/proctmp_coverage_test.go`) fails on any test directory with no
  untagged `_test.go` file importing `testkit` or `testkit/proctmp`
  directly; a tagged file or a transitive import does not count.
  `TestProctmp_LinkedOnlyIntoTests` (same file) fails if no untagged
  non-test file of `testkit` imports `proctmp`, if a non-test package other
  than `testkit` imports `proctmp`, or if a program (`package main`) links
  `testkit` or `proctmp` through any chain of the module's packages; the
  failure names the chain. It follows the imports of the module's non-test
  files, tagged ones included, since a build with their tags links them. A
  non-test package may import `testkit` only if no program links it, as with
  a helper that only tests import. The check is transitive because a
  direct-import rule misses chains: a `testkit` subpackage that `testkit`
  does not import can import `testkit` without a cycle, and a program's
  helper importing that subpackage would link `proctmp` into the program.
  Linked into a program, `proctmp` would point that program's `TMPDIR` at a
  dir the next recall test process reaps.
- **Anything that must outlive the process goes under `proctmp.Base()`,
  never `os.TempDir()`.** In a test process `os.TempDir()` is the process's
  instance, removed once the process has exited.
- **The go command's `go-build*` work dir is not reaped.** `go test`
  creates it in the original `$TMPDIR` before any test binary starts and
  removes it when it exits, so it leaks only when the go command itself is
  killed. The go commands of other projects on the host keep their live
  work dirs in the same `$TMPDIR`, and nothing tells a dead go command's
  dir from a live one's, so no recall code sweeps them. Within `<base>` the
  reaper touches only `recall-tmp`, and within that only `proc-*.lock` names
  and the instance dirs they guard.
- **For process-lifetime build artifacts** (a compiled `recall` binary built
  once behind `sync.Once`, where there is no single test to attach a cleanup
  to), do **not** mint a fresh random dir per run. Use the testkit
  stable-build-dir mechanism: `testkit.StableBuildDir(name)` returns a
  deterministic reused directory under `<cache base>/recall-testkit/<name>`,
  and `testkit.EnsureProcessArtifact(dir, build)` builds the artifact into an
  instance private to the calling process, `<dir>/proc-<random>/`, and
  returns its path; read the artifact only through that path. The process
  owns its instance through `LOCK_EX` on the sibling lock file
  `<dir>/proc-<random>.lock`, held until the process exits. Every call first
  reaps the instances whose lock it can take without blocking (their owner
  has exited). The reaper looks only at `proc-*.lock` names and their
  instance dirs, and leaves anything else in the stable dir alone. The dir
  therefore holds one instance per live process plus whatever processes that
  exited since the last call left behind, and nothing random lands under
  `$TMPDIR`. This (or the lock-free variant below) is the sanctioned pattern;
  copy it, don't reinvent a fresh `os.MkdirTemp` build helper.
- **A test process never waits on another test process for an artifact.**
  `EnsureProcessArtifact` blocks only on its own new instance lock, and no
  process writes into another's instance, so `build` writes in place and
  readers take no lock. Do not keep one copy of an artifact shared across
  processes behind a lock held for a process's lifetime: a process's first
  use of the artifact then waits out the whole run of every other holder,
  which couples unrelated test packages, and worktrees that each need their
  own `recall` binary at the same time; two processes taking two such locks
  in opposite orders (e.g. under `-shuffle=on`) deadlock until the
  `go test` timeout.
- **Lock-free, content-addressed variant — only for pure build artifacts.**
  `EnsureProcessArtifact` builds once per process. When the artifact is a
  **pure function of constant in-repo source** (no populated or mutable
  state), every process can share one build with no lock: name the dir by a
  hash of that source via `StableBuildDir`, reuse a finished artifact if one
  is already there, and otherwise build in a per-process `os.MkdirTemp`
  scratch dir *inside* the stable dir (removed by `defer`) and `os.Rename`
  the result onto its final name. The build must be path-independent (`go build -trimpath`, or
  otherwise keep the random scratch path out of the output) so racing builders
  on the same toolchain produce identical bytes and last-rename-wins is
  harmless. The fast-path reuse check must reject an obviously incomplete
  artifact (not a regular executable file, or zero-length) and rebuild over
  it, so a crash can't pin a bad cached copy. A source edit lands in a new dir
  instead of rewriting a binary another process may be exec'ing. Growth is one
  dir per distinct source revision (bounded by edits, not runs). Reference
  implementation: `compileFakeRecall` / `compileFakeRecallInto` in
  `test/eval/harness/force_max_total_test.go` (b.xnf).
  **Use `EnsureProcessArtifact` instead** when the artifact is populated or
  mutable state (e.g. the eval harness's `isolation-shared` SQLite database)
  or is built from inputs that change (e.g. the `surface-bin` `recall` binary
  built from the working tree, which differs between worktrees). There each
  process needs a copy that no other process rewrites while it reads or
  execs it.
- **The stable-dir cache base is fixed at package init, not per call.**
  `StableBuildDir` resolves its `<cache base>` (`os.UserCacheDir()`, falling
  back to `proctmp.Base()`) once when the `testkit` package initializes — before
  any test body runs — and holds it for the process. A test that later swaps
  `$HOME` or `$XDG_CACHE_HOME` (e.g. `cmd/recall`'s `isolate()`, which does
  `t.Setenv("HOME", t.TempDir())`) does **not** redirect the stable dir, and
  must not assume it does: the path is the process-launch cache base, not the
  per-test one. A hermetic test that needs the stable dir under its own
  location overrides the `stableCacheBase` package var for the test's duration
  (see `testkit/tempdirs_test.go`) — setting `XDG_CACHE_HOME` inside the test
  is a no-op against the already-resolved base. That override seam is
  testkit-internal: `stableCacheBase` is unexported, so only tests inside
  package `testkit` can swap it. Tests in other packages have no such override
  and must not depend on the stable dir's location.

### Requirement A — delete test artifacts once no longer needed

Artifacts that orchestrators and workers generate during Apiary work are in
scope too, not just the Go suites' temp trees.

- **Ad-hoc scratch outside the repo.** Probe output, dispatch prompts, and
  analysis files written to `/tmp` during grooming/implementation runs must be
  deleted once the run that produced them is done. They accumulate silently
  and no skill otherwise removes them.
- **The agent harness's live session-state directory must NEVER be touched
  by any sweep,** even when it sits under `/tmp`. It is not scratch — every
  running agent session on the host keeps its state there. Exclude it
  explicitly from every cleanup command.
- **Sweeps target only exact self-created prefixes.** `/tmp` and `$TMPDIR`
  are shared by every bot and repo on the host. Other repos own their own
  prefixes, and the Go build cache (`~/.cache/go-build`) serves every Go
  project on the host — never sweep those. Match the specific prefix your
  own run created and nothing broader.
- **Never sweep `$TMPDIR/recall-tmp`.** Its instances belong to recall
  test processes that may still be running, in any worktree; the next
  recall test process reaps the dead ones (see
  [Temp dirs in test code](#temp-dirs-in-test-code)). A `recall-*` glob
  matches it, so a sweep of your own `recall-*` scratch excludes it
  explicitly.

### Eval-output retention rule

Eval JSON under `test/eval/results/` is committed by convention, so it grows
monotonically unless pruned. The rule:

- **Evidence stays.** An eval run tied to a ticket's argument — cited in the
  ticket as the basis for a conclusion — stays in git as a durable artifact.
- **Transient runs are deleted** after their conclusion is recorded in the
  ticket. Once the number in the ticket says what the run was for, the raw
  JSON is no longer load-bearing; remove it in the same change that records
  the conclusion.
- This is **forward-looking.** Do not retroactively delete existing runs that
  are cited as evidence (e.g. the `b.h7s-groom-*` runs) — they are the record
  a ticket's argument rests on.
- **Six reports are test fixtures.** `test/eval/results/b.h7s-groom-run{1,2,3}.json`
  and `test/eval/results/b.dog-7b-chunks-run{1,2,3}.json` are inputs to
  untagged tests, which read them in place. `TestGoldenLegacyItemSetRegrade`
  (`test/eval/harness/golden_regrade_test.go`) re-grades their 48 `item_set`
  rows and asserts each recorded grade, score and reasoning — the proof that
  legacy grades stay comparable — after strictly decoding each report into
  the extended report, proving legacy reports still decode. The
  three `b.h7s-groom` reports are also the recorded legacy plans for
  `TestStorylineIsolation*` (`test/eval/harness/storyline_isolation_test.go`),
  which reads their plan query text, and `TestLegacyNonPerturbation`
  (`test/eval/harness/legacy_nonperturbation_test.go`), which replays
  their 60 `raw_invocation` strings verbatim; those recorded invocations
  must stay exactly as they are. Never
  delete, move, regenerate or hand-edit these six files: any change breaks
  `go test ./...`. No other JSON under `test/eval/results/` is a test input.

### Abandoned worktrees

`teardown_worktree` is the only thing that removes a `/do-bee` worktree, and
it is skipped whenever a run is killed or interrupted — so orphans persist.

- **The orchestrator that spawned a run owns its orphans.** During its next
  session on a given repo, it checks for and removes worktrees it created that
  no longer have a live run.
- **Confirm with the owner before removing,** and **never delete a worktree
  with uncommitted work without surfacing it first** — a killed run may have
  left in-progress edits worth recovering (deliberately preserved worktrees
  exist for exactly this reason).

### Requirement B — pre-flight disk check before a long suite

Before launching a long test suite (acceptance or eval), check free space —
`df -h "$HOME"` (or equivalent). If free space is below a sensible floor
(**~8 GB**), first clean your own stale `recall-*` scratch, never
`$TMPDIR/recall-tmp` (see Requirement A); if that doesn't clear it, **stop
and escalate rather than running.** A full acceptance/eval
run can consume a meaningful fraction of the remaining headroom, and a
disk-full failure mid-run cascades into unrelated bots' work.

With build artifacts in the stable dir, steady-state consumption is small and
bounded, so this is a cheap safety net — not a routine necessity, and not a
substitute for the stable-dir pattern above.

---

## Database notes: Topics

Review-time rules for code that reads or writes the Topic tables. The
store's design for them is in [topics.md](topics.md): storage and isolation
([§10](topics.md#10-storage-and-isolation)), liveness
([§11](topics.md#11-liveness)), the key pipeline
([§12](topics.md#12-the-key-pipeline-and-the-unicode-freeze)), the row budget
([§13](topics.md#13-the-row-budget)), the read bounds and the hash index
([§14](topics.md#14-the-read-bounds-and-the-hash-index)), batch spacing
([§15](topics.md#15-batch-spacing)), the staged writes and owner lease
([§9](topics.md#9-staged-writes-and-the-owner-lease)) and remove, delete and
deferred physical work
([§19](topics.md#19-remove-delete-and-deferred-physical-work)) and keys, aliases
and key versions ([§22](topics.md#22-keys-aliases-and-key-versions)). The doc
comments of `internal/store/topic_*.go` hold the code-level facts.

### Why Topic transactions are bounded by design

SQLite has one write lock. A Topic write that holds it for long delays every
other writer, including message search's synchronous query-log write, so
Topic work is split into bounded transactions. Skipping the Topic owner lease
does not avoid ordinary SQLite writer-lock waits. The write-lock ceiling
remains a release measurement target pending an authorized real-model check
on final code, as described in [the row budget](topics.md#13-the-row-budget).
The bounds are constants in
`internal/store/topic_txrecord.go` (and `topic_spacing.go` for the batch
spacing), the only places they are defined: reuse them, never restate a
figure.

### The read bounds

- **No Topic write transaction scans a whole Topic or a whole owner.** Beyond
  single-record reads, a Topic write transaction or ordinary read snapshot
  reads at most `TopicValueReadBound` (1,000) value rows. A read that would pass the bound
  stops and returns `ErrTopicReadBound`; the operation rolls back and signals
  that staging is required (a delete, which never stages, leaves its rows to
  clean-up instead). A merge uses the shared staged flow on either its source
  count threshold or a read-bound fallback.
  Status figures count owner-wide sets and selected cross-owner model/state
  ranges for admin from covering indexes, then subtract sparse non-live sets.
  They are bounded by the probe deadline
  instead ([topics.md §18](topics.md#18-status-figures)). Topic search is the
  other exception: lexical matching and semantic candidate reads cover the
  owner's live scope rather than charging the read bound; each leg returns
  only its top `max_total` + 1
  ([topics.md §21](topics.md#21-lexical-matching-and-scoring),
  [§25](topics.md#25-internal-semantic-and-hybrid-search)).
  Indexed owner-scoped background read-only checks have the narrow exception
  [below](#the-row-budget), with its exact scope in
  [topics.md §14](topics.md#owner-scoped-background-read-only-checks).
- **Every pinned `topic_values` access must be a `SEARCH`.** Reject every real
  value-table `SCAN`, including partial or covering index scans, and any added
  `ORDER BY` temporary B-tree relative to the canonical plans. A sought range
  may still cover an owner's stored rows or an admin count's selected ranges;
  the plan rule does not lower those read bounds. The guarded selection and
  sparse-state indexes and the authorized forward-migration deviation are in
  [topics.md §10](topics.md#10-storage-and-isolation).
- **By-bytes lookups go through the (stored Topic, hash) index.** The hash is
  `TopicValueHash` (fixed 64-bit FNV-1a), stored with every value. A lookup
  reads the entries of one hash under the owner, compares the bytes in Go
  (a hash match is only a candidate) and counts every entry it reads against
  the bound, matching or not. Both by-bytes and largest-live-value lookups
  include a live Topic's outstanding merged sources. A single-transaction
  merge's source rows and collapse-probe entries share one counter; its two
  largest-live-value lookups have one bounded counter each. The staged merge
  closes each bounded source snapshot before probing in separate bounded
  snapshots, continues even one collision bucket, and shares the staged alias
  add's continued largest-value walk
  ([topics.md §23](topics.md#23-merge-placement)). Flag any by-bytes read that bypasses
  `topic_values_by_hash` or the counter, and any change to the hash function
  (it invalidates every stored hash).
- **Key reads are bounded by what a Topic can hold, and alias add's lookups by
  named keys.** A Topic's key rows are read whole (at most 2,668), an alias add
  supplies at most the public call limit, below the store's
  `TopicInlineAliasKeys` probe threshold; its
  largest-live-value lookup counts every entry against the read bound, and alias
  remove compares in memory ([topics.md §22](topics.md#22-keys-aliases-and-key-versions)).
  Flag a key read that scans the owner's keys, and any key write
  outside `internal/store/topic_keys.go` (test-only seeding aside): every key
  row, key document and key version has one writer, the staged add's, the staged
  alias add's (its publish calls the helpers), merge's and lease abandonment's included.
- **Owner scoping is part of each statement,** never a filter applied after
  the read. Admin's owners read and status totals name no owner
  ([topics.md §18](topics.md#18-status-figures)). Background selection and
  phase checking compose owner-qualified streams in one snapshot; they do
  not scan unqualified cross-owner value rows. Vector-pass batches instead
  use their sanctioned, bounded cross-owner primary-key ranges under the
  write lock; they keep the ordinary read bound
  ([topics.md](topics.md#vector-pass-store-apis)).
- **Topic reads page by keyset, never offset,** over an index the schema
  already holds, and a Topic cursor is bound to the caller it was issued to
  and holds only that caller's own data. Flag a Topic page read that uses
  `OFFSET`, one that omits the owner from a get or list statement, or a
  cursor payload that carries an internal ID
  ([topics.md §17](topics.md#17-reads-and-topic-cursors)).
- **Liveness is decided in one place.** Which Topics and values a read,
  check or count covers is defined once, in `internal/store/topic_live.go`,
  in a set form and a row form that a test pins equal. Flag a Topic read
  that spells its own liveness predicate. Use its shared placement too:
  a live merged-in value belongs to the survivor at stored position plus
  offset; physically completing its move must not change a get/list keyset.
- **Every transaction that leaves once-live Topic value rows to clean-up, or
  deletes them, keeps the owner's [awaiting-purge count](topics.md#the-awaiting-purge-count) exact.**

### The row budget

- **A Topic transaction changes at most `TopicRowBudget` (1,000) rows** across
  the value table, the owners' value indexes and the vector table. Two groups
  of rows are outside the budget. The key-index rows (the Topics' key
  documents) are the key-index table class. The bookkeeping rows are only the
  kinds the transaction wrapper names (`TopicBookkeeping`): the owner and
  Topic records, the stage and lease records, the embedding state, the
  batch-spacing record and the owner-index creation. Flag a statement that
  puts a budgeted row under a bookkeeping kind.
- **The wrapper's refusal is a backstop.** A statement that passes the budget
  fails with `ErrTopicRowBudget` and rolls back; code should size its batches
  so it never fires.
- **Background read-only checks share one narrow exception.** It covers
  indexed ordinary-work and backlog selection and the phase-end check only.
  Review the owner-qualified traversals and their numeric read-only records
  against [topics.md §14](topics.md#owner-scoped-background-read-only-checks).
  It relaxes no write limit or user-facing read bound and permits no
  unqualified cross-owner value scan. Each owner reads at most its stored
  rows, including exclusions, with bounded retained memory and no write lock
  or owner lease. `runTopicTx` rejects both read-only kinds;
  every write-record checker remains strict. Ordinary selection uses disjoint
  noncurrent-model, failed and narrow nonfailed awaiting ranges; verify that
  exclusions count once and effective key version and merge placement determine
  heap order. Migrations 018–020 supply the guarded partial indexes. Upgrade
  priority checks seek model/outcome ranges and count each model-discovery
  candidate once before continuing strictly past its tuple. Backlog selection
  stops at each owner's eligible ordered prefix; phase checks retain migration
  017's stream. Preserve the owner guards so global model reads keep their
  model-prefixed access paths. Flag an overlapping
  whole-owner pass or an unbounded awaiting sort; the rationale is in the
  linked design.
- **Every Topic test proves the budget from the transaction record.** The
  record (`TopicTxStats`) lists each statement with its table class and rows,
  and the per-test hook in `testkit/topic_txlog.go` fails the test on a
  violation. Do not assert the budget from counts a test computes itself.
  The flip's conditional phase start is the sole message-transaction
  exception: it changes only the embedding singleton and emits no Topic
  record. Its tests prove atomicity alongside the active model and upgrade
  row ([topics.md §13](topics.md#13-the-row-budget)).

### Batch spacing

- **Topic batch transactions are 150 ms apart (`TopicBatchSpacing`), across
  processes.** A batch transaction changes nothing unless the spacing has
  passed since the previous batch's recorded end; an early attempt rolls back
  and waits with the lock released. One record serves every owner.
- **Why:** the busy handler re-polls a waiting writer at intervals of at most
  100 ms, so a gap longer than that gives every waiting writer, a message
  query's query-log write included, a try at the write lock between Topic
  batches. The premise is pinned to the linked SQLite runtime and bindings
  versions by a store test: a bump of either must re-verify the interval
  before the pin is updated.
- **Single-transaction writes, embedding-state reconciliation and seeding
  are unspaced.** `runTopicTx` sends
  exactly the batch kinds through the spacing runner, so a new batch kind
  needs no wiring of its own and a non-batch kind never waits. Flag a batch
  write that opens its own transaction around the wrapper.
- **The `embedding_state` kind is bookkeeping only.** It is neither a batch
  nor a visible commit. A model switch records one UPDATE of the singleton;
  a successful reconciliation that changes nothing emits no record. The
  record rules are in [topics.md §13](topics.md#13-the-row-budget).
- **Embedding outcomes use the spaced `worker_write` batch kind.** One mixed
  batch applies successes, refusals and charged failures with one set UPDATE
  of value rows. Its vector replacements keep the row budget and vector cap;
  read-only selection consumes no spacing. The conditional-write and retry
  rules are in [topics.md](topics.md#background-embedding-store-apis).
- **Preserve the worker checkpoint boundary and pooled cache policy.** Open
  worker attempts through the transaction runner so their due passive
  checkpoint runs after commit and hold measurement. Restore the connection's
  original automatic-checkpoint policy and return it before invoking an
  observer, including on unsuccessful exits. Post-transaction maintenance
  failures must preserve the transaction result and committed outcome counts;
  report them through the fixed, data-free stderr diagnostic. An already
  discarded connection needs no restoration or maintenance warning. Keep the
  vector-sized page cache in connection initialization so later pooled
  connections receive it too.
  The cache rationale is in [storage and isolation](topics.md#10-storage-and-isolation),
  and checkpoint and hold-metric semantics are in
  [the transaction record](topics.md#13-the-row-budget).
- **Phase end uses the spaced `phase_end` batch kind.** After the independent
  read-only check, it changes only the embedding singleton's phase under a
  phase-number guard, plus normal spacing bookkeeping. It is not a visible
  commit, takes no owner lease and writes no value or vector row. Its write
  gains no read-bound exemption
  ([topics.md](topics.md#the-topic-re-embed-phase)).
- **Vector-pass batches use the normal spacing and write limits.** Active
  partial and final empty batches commit spacing; inactive guards roll back
  without changing its durable end. Their phase, record-clear and completion
  rules are in [topics.md](topics.md#vector-pass-store-apis).
- **A merge completes earlier moves with the spaced `merge_completion`
  kind.** It finishes moves on both Topics before the visible commit so reads
  follow at most one redirect. Move batches preserve in-flight marks and
  never write a stage or lease or wait for one. The single-transaction commit
  waits through the owner's normal retry; a staged merge takes and renews that
  lease, then rechecks and completes moves before its bound checks. Publish
  verifies that none remains. The design and retirement invariants
  are in [topics.md §23](topics.md#23-merge-placement).
- **Clean-up completes moves through that same batch with `cleanup_batch`.**
  Its protection is stricter than foreground completion: it leaves values
  carrying any staging-stage reference or mark in place, even when live, and
  protects a leased stage even if anomalously finished. All value-changing
  clean-up kinds recheck that protection inside the write transaction. Seeded
  candidate streams limit raw reads before filtering, charge protected rows
  and duplicates, and deduplicate only mutation IDs. See
  [topics.md §20](topics.md#20-clean-up-and-the-expired-lease-sweep).
- **Time and waiting go through the store's seams.** The spacing reads
  `Store.now` and waits through the store's sleep seam, and lease expiry
  reads `Store.now` too, so a test steps the fake `Clock` and never sleeps
  for real.

The design is [topics.md §15](topics.md#15-batch-spacing) and the record's
contents [§13](topics.md#13-the-row-budget).

### The owner lease and staged writes

- **Every Topic write of an owner waits for that owner's lease through
  `Store.RetryTopicWrite`,** never a loop of its own, and never while holding
  a transaction. Physical merge completion has the exception described above.
  Reads never wait. A mixed embedding-outcome batch checks every affected
  owner's lease and waits only for those owners, with no transaction held.
  It only reads leases inside the mixed transaction: expiry rolls back the
  whole attempt, then a separate spaced one-owner cleanup re-reads the lease
  before abandoning it. Retry the whole batch with every outcome guard and
  affected lease rechecked. Flag cleanup inside the mixed transaction: several
  expired staged adds could exceed the two-Topic/key-set bound. The canonical
  flow is in [topics.md](topics.md#background-embedding-store-apis).
  A write affecting only other owners never waits for this lease. Flag a
  write that does not check each affected owner's lease in its own transaction.
- **A staged add reserves no cap usage.** The lease serialises the owner's
  writes, and publish applies recorded deltas without reading a value. Flag a
  staged step that decides a refusal after the checks, or one that reads a
  whole Topic.
- **Results do not depend on the threshold.** The staged flow reuses the
  visible commit's check function, so results, positions and errors match
  across it. A test of a new add, remove or alias check covers permitted
  inline and read-bound staged routes. Public acceptance limits are separate
  from store count thresholds: over-limit calls are refusal tests. Bounded
  setup calls cannot replace stage visibility, renewal, cancellation,
  abandonment, expiry/sweep and recovery proofs. Reuse the fixtures in the
  [test writing guide](../guides/test-writing-guide.md#topics).
- **An alias add stages nothing.** Its staged form (`StagedTopicAliasAdd`) takes
  the lease, reads in snapshots within the read bounds and writes only at its
  publish; all four staged kinds share `runTopicStaged`, so a new staged kind
  supplies steps and does not copy the flow. Flag a staged alias-add step that
  writes before the publish or a snapshot that passes a read bound.
- **A merge stages collapse marks that carry its stage.** Completing prior
  physical moves changes no visible state; the new marks affect no read, count
  or check until the stage is published.
  Publish applies recorded deltas without reading values for usage and shares
  the single-transaction merge's visible effects and physical inline decision;
  a read-bound fallback may still move and purge inline. Abandoned marks have
  no effect. The lease and lifecycle are in
  [topics.md §9](topics.md#9-staged-writes-and-the-owner-lease).
- **Topic writes report atomic current-key state.** Review the exact
  [six-result contract](../reference/surfaces.md#topic-write-results-and-retries):
  no historical flags, mutation counts or duplicate-history outcomes leak onto
  either surface. Each attempt rechecks authorization and current owner-scoped
  keys. Unchanged repeats have no extra data, usage or embedding effects;
  intervening writes reassert state under ordinary checks. Merge success must
  identify one current live survivor through retained relationships, inline
  retirement and deferred cleanup; missing or reassigned keys cannot gain
  stale success. Source rows are physical work, never receipts. The invariants
  are in [topics.md](topics.md#atomic-write-completion).
- **All six Topic write tools retain request-end cancellation and one
  reconnection retry.** Each belongs in `topicWriteToolNames`
  (`internal/mcp/requestend.go`, read by `mcp.IsTopicWriteTool`), so serve
  cancels unfinished work when its HTTP request ends. After a connection-level
  failure, the stdio bridge reconnects and retries once with unchanged arguments
  and caller declaration. Flag changed payloads or declarations, a third attempt,
  or a retry after caller cancellation or an ordinary tool refusal. Exhaustion
  does not prove noncommit. Flag a new write missing from the cancellation set,
  or any read (usage, get, search, list, owners) added to it: reads remain outside
  this set and keep their own one retry. Abandoned stages publish nothing;
  lease release, expiry and recovery remain required. The design is
  [topics.md §8](topics.md#the-request-end-tie).
- **Waits and holds go through seams.** The lease period is
  `RECALL_TOPIC_LEASE_TTL_MS` and the hold before publish is
  `RECALL_TOPIC_PAUSE_BEFORE_PUBLISH`, both test seams (see
  [setup.md](../operator/setup.md#test-seams)). The flow's design, including
  who renews, when the lease is released and what a killed process leaves, is
  [topics.md §9](topics.md#9-staged-writes-and-the-owner-lease); the doc
  comments of `internal/core/topics_staged.go`, `internal/store/topic_add.go`,
  `internal/store/topic_keys_staged.go`, `internal/store/topic_merge.go` and
  `internal/store/topic_lease.go` hold the code-level facts.

### vec0 deletes

Vector rows are deleted by primary key only: one prepared point delete per
derived key (`DELETE FROM topic_vectors WHERE vector_key = ?`). Flag any
vector delete by a key set (`IN (...)`) or a partition filter, because vec0
v0.1.6 answers those with a scan of the whole table whatever the set's size.
The point delete carries no owner predicate; its keys come from owner-scoped
value reads, the vector passes' sanctioned bounded cross-owner primary-key
ranges or compaction's checked slot mappings, so do not flag its absence.

Embedding replacement uses the same prepared point delete, even for a vector
not recorded on its value row, followed by an insert under that derived key.
Both vector operations and the value row's model/key-version update commit
atomically in one spaced worker batch, within the row budget and vector cap.
Failure outcomes never change vectors. Review the three stale-outcome guards
against [topics.md](topics.md#background-embedding-store-apis).

Row deletion has one function (`deleteTopicValueRows`,
`internal/store/topic_purge.go`): one set statement per table per batch for the
value rows and the value-index rows, and the point deletes for the vectors.
Flag a second copy of it, and a per-row delete of a value or index row.
The approved SR-8.1 merge-batch exception permits exactly one set UPDATE plus
one set DELETE per value/value-index table only for qualified physical merge
work; it does not exempt cleanup or publish by kind alone. Review its
`MergeWork` marker and exact-pair check against the canonical rule and rationale
in [topics.md, The purge primitive](topics.md#the-purge-primitive).

Two vector limits, both constants in `internal/store/topic_txrecord.go`: a
transaction deletes at most `TopicVectorCap` (250) vectors, and a visible
commit at most `TopicInlineVectorLimit` (64), because it writes the rest of its
change in the same transaction while the caller waits. A visible commit counts
every vector its values may have (one per value per model, whether or not it
exists), using the current and listed models from the embedding-state record
in the deleting transaction's snapshot, before it deletes, and deletes none of
the rows when the count passes
either inline limit. A clean-up purge batch counts the same way and sizes its
values so the row budget and `TopicVectorCap` both hold. Both limits are
ceilings: a batch may take fewer rows or vectors, never more. For value-row
purges, flag a deletion that counts only the vectors it finds, or deletes
part of the admitted rows. The design is
[topics.md §19](topics.md#19-remove-delete-and-deferred-physical-work).
Vector-only passes preserve value rows and count actual existing vectors
against the same cap. The approved partial-row obsolete-vector exception
allows a deletion batch to stop within one value's derived keys, with progress
at the last completed row and any obsolete record cleared atomically with
its key's deletion. Review its exact scope and rationale in
[topics.md](topics.md#vector-pass-store-apis); it adds no model-list bound and
relaxes no numeric limit or statement rule.
A plan assertion for each new Topic statement (`internal/store/schema_plan_test.go`)
catches a form that loses its index or point plan.

### vec0 vector space

vec0 v0.1.6 frees no chunk and reuses invalid slots only in a partition's
newest chunk. Topic clean-up deletes all-invalid older chunks and compacts
sparse partitions. The only direct shadow-table writes outside vec0's own
statements are a chunk deletion's two row deletes by chunk id; those two rows
count toward the row budget. Every moved vector uses vec0's point delete
and insert with exact bytes, and each compaction batch moves at most 64
vectors under its independent ceiling, retaining the ordinary vector cap.
Never delete a partition's newest chunk or write the message `embeddings`
table's shadow tables. Before changing sqlite-vec, rework the vector-space
code and pass the v0.1.6 layout pins in `internal/store/vec_test.go` on the
shipped WASM runtime; failures name the dependency and required rework.
The design and backup invariants are in [topics.md, Vector space](topics.md#vector-space).

---

## Review prioritization

Not all findings are equal. Review passes report in this order:

1. Security vulnerabilities — fix immediately
2. Logic errors — fix immediately
3. Surface-parity violations — fix before merge (see Surface parity above)
4. Host-neutrality violations — fix before merge (see Host neutrality above)
5. Missing tests — add before merge
6. Architecture problems — address in current work if feasible
7. Code quality — address if touched, don't go hunting
8. Style nits — let `gofmt`/`go vet` handle it; gofmt cleanliness is enforced
   repo-wide by the gate (see Formatting above), so don't hand-flag it
