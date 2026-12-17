# Engineering best practices

recall's engineering rules for reviewers, one practice per section.

## Surface parity

**Rule:** CLI and MCP are co-equal surfaces; MCP is served over stdio and
Streamable HTTP. Every capability presents the identical signature on both: no
surface-specific shortcuts, no extra fields on one surface, no divergent
semantics.

- A capability lands on every surface in the same change, with the same
  parameters, defaults, validation rules and error wording conventions.
- Response payloads are shared structs, byte-identical across surfaces (e.g.
  `*core.Page`).
- Bindings parse arguments and render results; all behaviour lives in one core
  implementation. A binding may stream a file or standard input into core's
  accumulator (`core.TopicValueInput`), never holding a whole large input, so
  both surfaces judge the same bytes. Review the Topic input bounds' precedence
  (bytes, count, then size and embedding, with duplicates, no-ops, missing
  targets and combined CLI inputs) against
  [topic-data.md, Topic input](../reference/topic-data.md#topic-input).
- Deliberate exceptions (e.g. `recall secrets check-exposure`, CLI-only because
  it reads the secrets file) are documented with rationale in
  [surfaces.md](../reference/surfaces.md), never left implicit.
- Topic operations share one description per operation
  (`internal/core/topics_describe.go`) as MCP description and CLI long help.
  Errors from tier 2 down are one catalogue text, bare on MCP and
  `recall: <text>` on the CLI; the tier-1 texts are each binding's, the one
  permitted difference. A success is `core.EncodeTopicResult`'s bytes on both,
  never a re-marshalled value. The poster privacy sentence is shared too
  (`core.PosterNotPrivateSentence`).

**The MCP transports.** `mcp.Tools()` (the canonical `toolNames`) is the one
source of tool descriptors for serve and the `recall mcp-stdio` bridge, which
advertises them from its own binary. The bridge forwards `tools/call` by name,
never rejects a tool name, and answers a call itself only when serve is
unreachable or the request is over serve's size limit (refused before
forwarding). Serve checks request size ahead of go-sdk's handler: keep the
SDK's body limit disabled (its plain-text 413 reaches a client as a bare
transport failure), and echo the request's `id` when it can be read
unambiguously, since a go-sdk client closes the session on a `null` one. Serve
and the bridge read the limit and message from `internal/mcp`
([mcp.md](../reference/mcp.md#transports)). Under revision 2026-07-28 the bridge
labels each result `resultType: "complete"` itself, because go-sdk v1.8.0 sets
it only in its own dispatch (go-sdk issue #1225); keep it until an SDK release
sets it on forwarded results
([mcp.md](../reference/mcp.md#recall-mcp-stdio)). Every JSON number in every
forwarded tool result must stay exact under both legacy and modern revisions,
in `structuredContent` and all other nested fields, even when adding
`resultType` or `serverInfo` metadata. Preserve raw results before SDK decoding,
which can round or reject valid numbers; never regenerate forwarded payloads
through `float64`.

### Recorded deviation: query `intent` requiredness

`intent` has identical semantics on both surfaces, but is **required on fresh
MCP `recall_query` calls** and **optional on the CLI**: only MCP has a
machine-read schema an agent reliably fills, and on the CLI a hard requirement
is friction with no capture guarantee. This is the one sanctioned per-surface
difference for `intent` ([query.md](../reference/query.md#recall_query)).

### Recorded deviation: caller declaration

A caller declares its poster ID with the same meaning on both surfaces, a claim
read only by core's access gate, but the **carrier differs**: on the CLI the
mutually exclusive global flags `--principal <id>` and `--principal-env <VAR>`;
on MCP a request header (`mcp.PrincipalHeader`), set by the bridge from those
flags or by a direct HTTP client. It is **never a tool argument or schema
property**, because the model driving an MCP session must never see or set its
own identity. Invariants:

- Identity is read **per request**, only from that request's header, never
  cached. An absent or empty header, an unset or empty named variable, or an
  empty `--principal` is **no declaration**; there is no built-in variable name
  and no implicit caller from the environment.
- The flags are environment, not query parameters: they never join a
  cursor-exclusivity offender list. `recall serve`, `supervise`, `secrets` and
  the hidden `install` group reject both (`rejectsCallerFlagsAnnotation`);
  `install` also carries `invocationLogExemptAnnotation`, so no install path
  opens the state database to log a rejection.
- **Invocation-log rows** follow
  [query-log.md, The invocation log — evidence contract](../operator/query-log.md#the-invocation-log--evidence-contract).
  One function, `rejectionRowInput` (`cmd/recall/principal.go`), derives
  `raw_input` and `error_text` from parse data, never from error prose; the
  unknown-name cut is where cobra's resolver stopped, or, for a runnable group
  with no flag error, pflag's first positional. **The Topic keep-rule** (only
  the command path, the flag names the command or root defines, and `--`
  survive; every other token becomes `core.CallerPlaceholder`, and an
  undefined flag never swallows a following `--`) runs inside it, ahead of the
  unknown-name reading. Only tier-1 Topic rejections write a row. On MCP the
  dispatch middleware (`internal/mcp/middleware.go`) passes no argument bytes,
  and core's `buildInvocationLogRecord` is the single point that turns empty
  input into `{}`.
- Serve never logs or records a request header. Every client that sends it
  (the bridge, check-exposure's admin `recall_status` call) is built by
  `newPrincipalClient` (`cmd/recall/mcpstdio.go`): no redirects, and the header
  only for the configured endpoint's host:port, since it may be the admin
  secret.
- The declaration travels only as `core.CallerDeclaration`, which never renders
  its value: every `fmt` verb and JSON or text marshalling give
  `core.CallerPlaceholder` (`[redacted]`), and a reflective print shows only an
  address because the claim sits behind a pointer; keep it there. It is never
  part of a cursor or a `query_log` or `topic_query_log` input
  ([topics-reads.md §17](topics-reads.md#17-reads-and-topic-cursors)). A secret
  declaration comes only through `--principal-env`, never argv.

The caller-facing statement is in
[surfaces.md](../reference/surfaces.md#caller-declaration) and
[mcp.md](../reference/mcp.md#what-every-tool-shares).

### Guidance parity: query-shape advice lives in FOUR places

Query-shape and mode advice (browse vs. lexical vs. hybrid, good and bad
example pairs) is in `.claude/skills/eval-planner/SKILL.md`,
[query.md](../reference/query.md#recall-query), the `recall query --help` text
(`cmd/recall/query.go`) and the MCP tool description (`queryToolDescription`,
`internal/mcp/server.go`). **Rule:** change all four in the same change, then
grep the repo for the old wording's distinctive phrases. The eval planner
learns the CLI only from `--help`, so a docs-only fix leaves the copy that
steers behaviour stale.

## Go toolchain

**Rule:** build and test recall only with Go 1.26.x, the version `go.mod`
names. Go 1.27 ships Unicode 17 tables and breaks the Unicode 15 freeze
([topics-bounds.md §12](topics-bounds.md#12-the-key-pipeline-and-the-unicode-freeze)).
Never let `GOTOOLCHAIN` switch versions.

## Error handling

**Rule:** check every error; make messages actionable.

- Never discard an error with `_` unless the impossibility is obvious at the
  call site, and then say why. Wrap with context across a package boundary.
  `defer` cleanup right after acquisition. Messages say what went wrong and
  what to do (the Makefile's "fail fast naming the missing backend").
- **Identity and secret errors are fixed texts:** never a declared value, a
  secret, its length or file content, and never whether a declaration
  resembled the admin secret; `status` and the operator docs keep them
  actionable. `test/acceptance/secrets_never_exposed_test.go` sweeps every place
  a value could surface; add any new place to it.
- **Topic errors** are one catalogue in core (`internal/core/topics_errors.go`),
  one per call at the earliest tier, never carrying submitted text; store
  errors are dropped at the core boundary, not wrapped
  ([topics-callers.md §3](topics-callers.md#3-errors-and-tiers)).
- **Recover panics only on the resident per-request path:** the MCP tool
  handlers and rejection recorder (`internal/mcp/recover.go`) and the
  availability probe goroutines (`internal/availability/probes.go`,
  `ProbeSupervisor`), which also run in one-shot CLI commands. A recovered
  panic stays in its request (an `isError` result, a dropped recorder panic, a
  probe reporting its dependency down) and never exposes its detail. Handlers
  and the recorder log the stack; probes follow the logging policy in
  [availability.md, Status is always responsive](../operator/availability.md#status-is-always-responsive).
  Share `*availability.Probes`; never copy it after first use or change its
  fields during use. New MCP tools inherit recovery from the registration loop.
- **A handler's `recover` does not reach goroutines it spawns,** so a
  request-path goroutine that can panic recovers for itself: the status Topic
  block (`internal/core/status_topics.go`; a panic omits the block) and a staged
  write's lease renewal (`internal/core/topics_staged.go`; a panic or failed
  renewal fails the call with the tier-2 database-unavailable error and
  abandons its stage). The `Status` fan-out goroutines need none: every
  dependency call runs in a recovering probe.
- **The one exception off the request path** is serve's per-instance connector
  factory and cycle loop (`internal/serve/connectors.go`): panics follow the
  probe logging policy per instance, record durable `internal` health and retry
  with bounded backoff, leaving other instances unaffected
  ([ingester.md §1j](ingester.md#1j-connectors-in-serve)).
- **Everything else crashes by design; do not add `recover`:** startup and
  model-config checks, runtime open, ingest and every background worker (Topic
  clean-up and its sweep, the Topic embed worker and its goroutines, the
  vector-pass worker), Topic model reconciliation, the upgrade engine and
  orphan cleanup, the serve host, the transport shutdown watcher, and the
  supervisor (its children survive and are adopted,
  [supervisor.md §12](supervisor.md#12-failure-posture)). A startup check's or
  Topic model reconciliation's returned error fails startup
  ([topics-storage.md, The current Topic model](topics-storage.md#the-current-topic-model));
  the Topic background workers log theirs once per streak as fixed classes and
  retry
  ([topics-remove-cleanup.md §20](topics-remove-cleanup.md#20-clean-up-and-the-expired-lease-sweep),
  [topics-embedding.md, The Topic embed worker](topics-embedding.md#the-topic-embed-worker)).
  After a recovered probe panic in the ingest availability gate, ingest
  proceeds; the gate refuses only on a successful read of an upgrade in
  progress.

## Testing

Test rules live in [docs/guides/test-writing-guide.md](../guides/test-writing-guide.md)
(the entry point to the contracts and Topic test rules beside it) and the
review checklist in [docs/guides/test-review-guide.md](../guides/test-review-guide.md).

## Formatting

**Rule:** all committed Go code is gofmt-clean **repo-wide** at all times; never
scope a format check to a diff. Two checks read `gofmt -l .` over the whole tree
(stdout, stderr and exit status, so a file that does not parse fails too): a
gofmt test in every untagged `go test ./...` (its cache can serve a stale PASS;
`-count=1` and CI catch it), and `make fmt-check`, the always-fresh,
read-only authoritative gate. The fix is a deliberate `gofmt -w .`.

## Host neutrality

**Rule:** nothing in recall is specific to any bot host. No tracked file
contains a code path, config or state read, environment-variable name, naming or
key-derivation rule, default, flag, example or assumption specific to a bot
host, across source, tests, fixtures, testdata, generated files, docs, shipped
config and committed eval results. No tracked file and no commit message names a
bot host, even in a disclaimer or a negative statement.

recall reads only: its state directory (with `model_config.yaml` and
`topics.yaml`); the environment variables in the operator docs
([setup.md](../operator/setup.md)) and files an operator names in them;
`supervisor.yaml` and `secrets.env` in `$XDG_CONFIG_HOME/recall/` (or
`~/.config/recall/`), or the secrets path in `RECALL_SECRETS_FILE`; paths named
in `supervisor.yaml` (sidecar binaries, model directories, and the
`embedder.runtime_lib_dir` and `chunker.runtime_lib_dir` directories, whose
entries the loader lists); the supervisor control directory,
`$XDG_STATE_HOME/recall/supervisor` (or `~/.local/state/recall/supervisor`);
and `/proc` (`/proc/<pid>/stat`, `/proc/<pid>/fd`, `/proc/net/tcp` and
`/proc/net/tcp6`), to check a child's start identity and which process owns a
port. Narrow systemd allowances apply. `deploy/recall-supervise-start`
may query and
use the systemd user-manager client, reading `XDG_RUNTIME_DIR` and
`DBUS_SESSION_BUS_ADDRESS` only for those calls. Neither variable reaches the
loop, supervisor or serve. This grants no other reads of another program's
files, directories or environment variables, including the manager's
environment. The installed `deploy/recall-supervise.service` additionally
uses systemd's `MAINPID` substitution only as its stop-action ownership
guard. It is a command argument to that action, never an input to the loop,
supervisor or serve; no process environment is inspected.
`recall supervise stop` may additionally query whether that one installed
user unit is loaded and, only on a successful loaded response from a reachable
manager, issue `systemctl --user --no-block stop recall-supervise.service`
to cancel pending recovery. It carries only `HOME`, fixed `PATH`/`LANG` and
the same two connection variables to the bounded client calls. No other
unit, mutating verb or manager variable is allowed. The nonblocking request
also permits the unit's own ExecStop to use this path without waiting on itself.

Enforcement:

- `TestHostNeutralityRepoWide` (`testkit/host_neutrality_lint_test.go`)
  searches every tracked file (binaries included) and every reachable commit
  message against its pattern list, and never skips. The list is a floor:
  patterns are added, never dropped or narrowed. It has no exclusion or escape,
  and none is ever added: fix a chance match by regenerating or rewording the
  content or choosing another module version, and reword a matching commit
  message before it reaches `main`.
- `TestHostNeutralFilesRepoWide` (`testkit/host_neutrality_files_lint_test.go`)
  checks tracked paths and content (not commit messages) for internal process
  references, numbered requirement labels and host names. Its one exception is
  `internal/store/migrations/*.sql`, pinned by migration hashes.

Review floor: the patterns catch names, not behaviour. Reject host-specific
behaviour that dodges them: reading another program's state directory, keying
on its environment variables, copying its naming or key-derivation rules.
Tracked files use placeholder IDs only (the instance `work`, the poster ID
`work:U0EXAMPLE01`, the conversation ID `C0EXAMPLE01`).

## Secrets

**Rule:** every secret value lives in one recall-only file and never leaves it:
not on argv, in a log, a row, status, an error, an MCP config, a doc, an external
record or the repo. Code: `internal/config/secrets.go`. Location, format,
acceptance checks, states and the strength rule are in
[secrets.md](../operator/secrets.md).

- **Paths, never secrets.** The supervisor passes `XDG_CONFIG_HOME` and
  `RECALL_SECRETS_FILE` to serve and never opens the file ([supervisor.md §10](supervisor.md#10-least-privilege)).
- **File readers** are those the operator doc lists, only in a connector deployment
  or under a config error; serve re-reads each Slack Reader Key with every
  load check at each authentication of that Reader
  ([ingester.md §1k](ingester.md#1k-the-slack-connector)). A Topic command
  reads it after its read-only deployment resolution and before classifying the
  caller, writing a rejected or insecure secret's line first on stderr. The one
  exception, `recall secrets check-exposure`, only counts
  (`config.SecretMatcher`) and uses a value only as the header of its own
  loopback `recall_status` call.
- **Acceptance order.** A missing file is not an error. Otherwise the first
  failing check rejects the whole file, in order: regular file (no link
  followed), owner, permission bits, outside the state directory and every git
  work tree, readable, line syntax. Errors name the path, the problem and a
  parse failure's line number, never content.
- **Admin states.** `rejected` and `insecure` are not errors: one stderr line,
  and admin disabled. The strength rule keeps the secret from parsing as a
  poster ID, so it can never equal a declared one.
- **Never exposed.** A loaded value renders as `[redacted]` in every format.
  Only three places read it (`config.Secret.Reveal`): the caller comparison, the
  exposure check's status call, and serve's connector token provider. Each
  Reader's provider hands its token only to that Reader's client, for its
  `Authorization` header.
- **Tests** generate every secret at run time and never print one
  ([test-writing-contracts.md, Secrets are generated at run time](../guides/test-writing-contracts.md#secrets-are-generated-at-run-time-and-never-shown)).

## Test artifact & disk hygiene

**Rule:** every artifact a test or agent run writes has a named owner that
removes it, or lives in one reused location that cannot accumulate. The home
filesystem is finite and shared with other bots, and on a development host
`os.TempDir()` may resolve onto it with **no reaper**: never assume `$TMPDIR`
is reaped.

### Temp dirs in test code

- **Every `os.MkdirTemp` has an owner that removes it** (`t.Cleanup`, a
  `TestMain` removal after `m.Run()`, or a `defer`).
- **Every test process gets a private, reaped temp dir (`testkit/proctmp`),**
  because owners do not run on a `go test -timeout` panic, a kill or a reboot.
  At init it claims `<base>/recall-tmp/proc-<random>/`, held by `LOCK_EX` on
  the sibling `.lock` until exit, points `TMPDIR` (and `GOTMPDIR` when set) at
  it, and reaps every instance whose lock it can take; a re-executed child
  claims a sibling. A failed claim prints one `proctmp:` line and leaves
  `TMPDIR` unchanged. Paths grow by up to 27 bytes, so keep a unix socket's dir
  short (`prepareShortStateDir` in `test/acceptance/mcp_stale_socket_test.go`).
- **Every test package links `proctmp`, and only test code does.** `testkit`
  imports it; a package that does not import `testkit` blank-imports
  `testkit/proctmp` from an untagged `_test.go` file.
  `testkit/proctmp_coverage_test.go` enforces both, transitively over the
  module's non-test imports, tagged ones included: a program linking `proctmp`
  would point its `TMPDIR` at a dir the next test process reaps.
- **Anything that must outlive the process goes under `proctmp.Base()`**, never
  `os.TempDir()`. The reaper touches only `recall-tmp`'s `proc-*.lock` names
  and their dirs; no recall code sweeps the go command's `go-build*` dirs.
- **Process-lifetime build artifacts** never get a fresh random dir per run: use
  `testkit.StableBuildDir(name)` with `testkit.EnsureProcessArtifact(dir,
  build)` (a per-process locked instance; read it through the returned path).
  Never share one copy behind a process-lifetime lock: it couples unrelated
  packages and worktrees, and opposite-order locks deadlock.
- **The lock-free, content-addressed variant is only for pure build artifacts**
  of constant in-repo source: a dir named by the source's hash, a
  path-independent build (`-trimpath`) renamed into place, and a reuse check
  that rejects an incomplete artifact (reference: `compileFakeRecall` in
  `test/eval/harness/force_max_total_test.go`).
- **The stable-dir cache base is fixed at package init;** a later swap of
  `HOME` or `XDG_CACHE_HOME` does not move it. Only package `testkit`'s tests
  may override it (`stableCacheBase`); others must not depend on its location.

### Requirement A — delete test artifacts once no longer needed

- Ad-hoc scratch an agent run writes to `/tmp` is deleted when the run is done.
- **Never touch the agent harness's live session-state directory,** even under
  `/tmp`; exclude it from every cleanup command.
- **Sweep only exact self-created prefixes:** `/tmp`, `$TMPDIR` and the Go
  build cache serve every bot and project on the host.
- **Never sweep `$TMPDIR/recall-tmp`:** its instances may belong to live recall
  test processes. A `recall-*` glob matches it, so exclude it explicitly.

### Eval-output retention rule

Commit eval output only when a test reads it as a fixture; record other runs'
conclusions in an external run record and remove the output. The six
immutable fixtures, `test/eval/results/groom-run{1,2,3}.json` and
`test/eval/results/7b-chunks-run{1,2,3}.json`, are read byte for byte by
untagged tests in `test/eval/harness/`: never delete, move, regenerate or
hand-edit them.

### Requirement B — pre-flight disk check before a long suite

Before a long suite (acceptance or eval), check free space (`df -h "$HOME"`).
Below about **8 GB**, first clean your own stale `recall-*` scratch, never
`$TMPDIR/recall-tmp`; if that is not enough, **stop and escalate rather than
run**, because a disk-full failure cascades into other bots' work.

## Database notes: Topics

Review rules for code that touches the Topic tables; the design is in
[topics.md](topics.md) and the files it indexes.

### Bounded transactions

SQLite has one write lock, and a long write delays every writer, message
search's query-log write included, so Topic work and the Cutover Purge share
bounded transactions. The bounds are constants in
`internal/store/topic_txrecord.go` and `topic_spacing.go`, defined only there:
reuse them, never restate a figure.
The write-lock ceiling remains a release measurement target
([topics-bounds.md §13](topics-bounds.md#13-the-row-budget)).

- **Read bound.** Beyond single-record reads, a Topic write transaction or
  ordinary read snapshot reads at most `TopicValueReadBound` value rows, or
  stops with `ErrTopicReadBound` and signals staging. Only status figures
  ([topics-reads.md §18](topics-reads.md#18-status-figures)), Topic search's
  legs ([topics-search.md §21](topics-search.md#21-lexical-matching-and-scoring))
  and the background read-only checks below are exempt.
- **Every pinned `topic_values` access is a `SEARCH`.** Reject a value-table
  `SCAN` (partial or covering included) and any added `ORDER BY` temporary
  B-tree ([topics-storage.md §10](topics-storage.md#10-storage-and-isolation));
  each new statement gets a plan assertion in
  `internal/store/schema_plan_test.go`.
- **By-bytes lookups** go through `topic_values_by_hash` (`TopicValueHash`),
  compare bytes in Go and count every entry read. Flag a bypass of the index or
  counter, and any change to the hash function, which invalidates every stored
  hash ([topics-bounds.md §14](topics-bounds.md#14-the-read-bounds-and-the-hash-index)).
- **Key reads** are bounded by what a Topic holds. Flag one that scans the
  owner's keys, and any key write outside `internal/store/topic_keys.go`
  ([topics-keys-merge.md §22](topics-keys-merge.md#22-keys-aliases-and-key-versions)).
- **Owner scoping is part of each statement,** never a filter after the read.
  The sanctioned cross-owner reads are admin's owners read, status totals and
  vector-pass batches' bounded primary-key ranges. Flag `OFFSET`, a
  get or list that omits the owner, or a cursor carrying an internal ID
  ([topics-reads.md §17](topics-reads.md#17-reads-and-topic-cursors)).
- **Liveness is decided once,** in `internal/store/topic_live.go`. Flag a read
  that spells its own predicate; completing a merged value's move must not
  change a get or list keyset.
  [Semantic Catch-Up](semantic-search.md#semantic-catch-up) reuses its
  final-non-live rule for completion; ordinary reads retain
  their liveness/visibility rule. These cross-owner counts are status totals
  under the rules above, with the same plan assertions and write bounds.
- **The awaiting-purge count stays exact** wherever once-live value rows are
  left to clean-up or deleted
  ([topics-storage.md, The awaiting-purge count](topics-storage.md#the-awaiting-purge-count)).
- **Row budget.** A wrapped transaction changes at most `TopicRowBudget` rows
  across Topic values, value indexes, vectors and the purge's
  [message-table classes](topics-bounds.md#13-the-row-budget). Count trigger
  effects, including one `item_conversation_counts` change per deleted item.
  Key-index rows and the kinds `TopicBookkeeping` names, including
  `connector_purges` and `connector_purge_conversations`, are outside it.
  Flag a budgeted row under a bookkeeping kind. `ErrTopicRowBudget` is a
  backstop: size batches so it never fires.
- **Background read-only checks** (ordinary-work and backlog selection, the
  phase-end check) share one narrow exception that relaxes no write limit or
  user-facing read bound and permits no unqualified cross-owner value scan;
  `runTopicTx` rejects both read-only kinds. Review them against
  [topics-bounds.md §14](topics-bounds.md#owner-scoped-background-read-only-checks);
  flag an overlapping whole-owner pass or an unbounded awaiting sort.
- **Tests prove the budget from the transaction record** (`TopicTxStats`),
  never from counts they compute.

### Batch spacing

- **Topic and Cutover Purge batches are `TopicBatchSpacing` apart, across
  processes,** through one shared record; an early attempt rolls back and
  waits with the lock released. The interval exceeds the busy handler's
  100 ms re-poll, a premise a store test
  pins to the SQLite runtime and bindings versions: a bump of either re-verifies
  it ([topics-bounds.md §15](topics-bounds.md#15-batch-spacing)).
  Explicit test timing overrides follow the
  [test pacing rules](../guides/test-writing-topics.md#waits-holds-and-clocks);
  production, release and fairness checks keep the default interval.
- **`runTopicTx` routes exactly the batch kinds through the spacing runner;**
  single-transaction writes, embedding-state reconciliation and seeding are
  unspaced. The purge kind `connector_purge_batch` uses that runner too.
  Flag a batch write that opens its own transaction around it or adds a
  second spacing loop.
- **Each batch kind keeps its design's rules:** `worker_write`, with its
  checkpoint and pooled-cache policy
  ([topics-embedding.md, Background embedding store APIs](topics-embedding.md#background-embedding-store-apis)),
  `phase_end`
  ([topics-embedding.md, The Topic re-embed phase](topics-embedding.md#the-topic-re-embed-phase)),
  vector-pass batches
  ([topics-embedding.md, Vector-pass store APIs](topics-embedding.md#vector-pass-store-apis)),
  `merge_completion` ([topics-keys-merge.md §23](topics-keys-merge.md#23-merge-placement))
  and `cleanup_batch`
  ([topics-remove-cleanup.md §20](topics-remove-cleanup.md#20-clean-up-and-the-expired-lease-sweep)).
- **Time and waiting go through the store's seams** (`Store.now`, the sleep
  seam), so a test steps the fake `Clock` and never sleeps for real.

### The owner lease and staged writes

- **Every Topic write waits for its owners' leases through
  `Store.RetryTopicWrite`,** never a loop of its own and never while holding a
  transaction (physical merge completion excepted); reads never wait. Flag a
  write that does not check each affected owner's lease in its own
  transaction, and cleanup inside a mixed embedding-outcome transaction.
- **A staged add reserves no cap usage:** publish applies recorded deltas
  without reading a value. Flag a staged step that decides a refusal after the
  checks or reads a whole Topic, a staged alias-add step that writes before
  publish, or a merge mark that affects a read before publish
  ([topics-staged-writes.md §9](topics-staged-writes.md#9-staged-writes-and-the-owner-lease)).
  All staged kinds share `runTopicStaged`.
- **Results do not depend on the threshold:** the staged flow reuses the
  visible commit's check function. A test of a new add, remove or alias check
  covers the inline and read-bound staged routes, and bounded setup calls never
  replace the stage lifecycle proofs
  ([test-writing-topics.md, Staged writes, input limits and merges](../guides/test-writing-topics.md#staged-writes-input-limits-and-merges)).
- **Writes report atomic current-key state**
  ([topic-overview.md, Topic write results and retries](../reference/topic-overview.md#topic-write-results-and-retries);
  [topics-bindings.md, Atomic write completion](topics-bindings.md#atomic-write-completion)).
  Flag a historical flag, mutation count or duplicate-history outcome on
  either surface, and a missing or reassigned key gaining stale success.
- **The six write tools keep request-end cancellation and one reconnection
  retry** (`topicWriteToolNames`, `internal/mcp/requestend.go`). Flag a write
  missing from the set, a read added to it, a changed retry payload or
  declaration, a third attempt, or a retry after caller cancellation or a tool
  refusal ([topics-bindings.md §8](topics-bindings.md#the-request-end-tie)).
- **Waits and holds go through seams** (`RECALL_TOPIC_LEASE_TTL_MS`,
  `RECALL_TOPIC_PAUSE_BEFORE_PUBLISH`, `RECALL_SLACK_START_WAIT_MS`;
  [serve.md, Test seams](../operator/serve.md#test-seams)).

### vec0 deletes

Vector rows are deleted by primary key only: one prepared point delete per
derived key (`DELETE FROM topic_vectors WHERE vector_key = ?`). Flag a delete by
a key set (`IN (...)`) or a partition filter: vec0 v0.1.6 answers those with a
whole-table scan. Its keys come from owner-scoped value reads, the vector
passes' bounded ranges or compaction's checked slot mappings, so do not flag the
missing owner predicate. Embedding replacement uses the same point delete, then
an insert, in one spaced worker batch with the value row's update; failure
outcomes leave vectors intact. Review the three stale-outcome guards against
[topics-embedding.md, Background embedding store APIs](topics-embedding.md#background-embedding-store-apis).

Row deletion has one function (`deleteTopicValueRows`,
`internal/store/topic_purge.go`): one set statement per table per batch, plus
the vector point deletes. Flag a second copy, or a per-row delete of a value or
index row. The merge-batch exception applies only to qualified physical merge
work ([topics-remove-cleanup.md, The purge primitive](topics-remove-cleanup.md#the-purge-primitive)).

A value-row purge counts every vector its values may have (one per value per
model) against `TopicVectorCap` and, in a visible commit,
`TopicInlineVectorLimit`, before deleting. Flag one that counts only the
vectors it finds, or deletes part of the admitted rows
([topics-remove-cleanup.md §19](topics-remove-cleanup.md#19-remove-delete-and-deferred-physical-work)).

### vec0 vector space

Never delete a partition's newest chunk or write the message `embeddings`
table's shadow tables. The only direct shadow-table writes are a chunk
deletion's two row deletes by chunk id, which count toward the row budget; every
moved vector uses vec0's point delete and insert with exact bytes. Before
changing sqlite-vec, rework the vector-space code and pass the v0.1.6 layout
pins in `internal/store/vec_test.go` on the shipped WASM runtime
([topics-remove-cleanup.md, Vector space](topics-remove-cleanup.md#vector-space)).

## Review prioritization

Review passes report in this order:

1. Security vulnerabilities — fix immediately
2. Logic errors — fix immediately
3. Surface-parity violations — fix before merge
4. Host-neutrality violations — fix before merge
5. Missing tests — add before merge
6. Architecture problems — address in current work if feasible
7. Code quality — address if touched, don't go hunting
8. Style nits — leave to `gofmt`/`go vet` (Formatting); don't hand-flag them
