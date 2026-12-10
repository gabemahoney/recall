# recall evals

This directory holds two evals: the retrieval eval, described here, and the
name-matching eval, in [NAME-MATCHING.md](NAME-MATCHING.md).

The retrieval eval is a repeatable end-to-end evaluation of recall's
retrieval quality: a realistic Slack-shaped corpus, a hand-labeled
natural-language query set, and a harness that hands the whole batch of
questions to one repo-local planner skill (`.claude/skills/eval-planner/`).
The skill designates one `recall query` invocation per question; the harness
executes each and grades the results.

The eval-planner skill is the only planner: there is no backend selection,
availability probe or fallback. It runs headlessly via `claude -p` on a
pinned model and requires a signed-in Enterprise Claude login. The harness
passes inherited `ANTHROPIC_*` variables through to the CLI; see
[Permission model](#permission-model) for the environment rules.

Run the eval from a shell where the CLI's sign-in is visible. A sandboxed
shell that hides it fails with `Not logged in`. Hosts with only an API
gateway credential are unsupported and get the `batch: invoker failed`
abort, with no graded report.

## What the corpus is

The "Hobby House" workspace: 1011 hand-authored messages (991 ingestable + 20
DM negative fixtures) across seven channels plus one DM, spanning six weeks
(2026-08-03 → 2026-09-11). Seven users with distinct voices and one bot
(`recall-bot`, Monday digests):

| channel     | flavor                                                                |
|-------------|-----------------------------------------------------------------------|
| `#general`  | logistics, weekly bot digests, the pizza-ORDERING thread              |
| `#food`     | Bob's pork-chops sagas (brine, reverse sear), brisket, pizza-DOUGH    |
| `#movies`   | Alice's weekly rec threads, *Licorice Pizza*, Bob's food-movie picks  |
| `#dogs`     | Dana's crate/recall training, breeds, vet bills                       |
| `#dev-help` | Chris's debugging threads (`TS2345`, the Sept deploy failure)         |
| `#music`    | Eve's Friday playlists, the Khruangbin gig                            |
| `#zine`     | Grace's standing rules for Frank and her later reversals of them      |
| DM          | refused by the legacy Slack mapping the eval loads through, proving DM content can't leak into results |

Deliberate ambiguity is planted (three unrelated "pizza" conversations,
dog-recall vs recall-bot, a cooking metaphor in #dev-help, a passing pork
mention in #dogs) so retrieval quality is measurable, plus exact-token pivots
(`TS2345…`, `connect ECONNREFUSED 127.0.0.1:5432`, "Lardo") for the lexical
mode.

`#zine` is the decisions-and-reversals storyline behind the
`current-decision` category: a correct answer must surface the decision in
force rather than an older version. It covers an explicit reversal weeks
later, an implicit replacement of an unset default, a "remember X" retracted
minutes later in the same chunk, a value revised twice, an indirect "never
mind" that doesn't name the topic, and an evergreen control. The decision
matrix is the header of [`corpus/src/zine.yaml`](corpus/src/zine.yaml).

Layout:

- `corpus/src/*.yaml`: hand-authored storylines (source of truth)
- `corpus/manifest.yaml`: channels, users, personas, time range
- `corpus/corpus.jsonl`: generated Slack-shaped message records, one per line
- `corpus/index.json`: `channel/conversation#index → ts` (labeling aid)
- `concepts/concepts.json`: the concept table for the deterministic fake
  embedder (`RECALL_EMBEDDER=fake`), shared by ingest and query so semantic
  ranking is meaningful offline
- `queries/queries.yaml`: 26 labeled queries
- `gen/`, `harness/`, `cmd/`: generator and harness code

Regenerate after editing storylines:

    go run ./test/eval/cmd/gencorpus

The generator is deterministic, so unchanged sources reproduce
`corpus.jsonl` byte for byte. Tests fail when the committed output is stale
or a regeneration shifts a labeled ts, printing the fix.

## How a run works

    go run ./test/eval/cmd/eval

1. Ingests `corpus.jsonl` into a fresh temp state dir through the legacy
   Slack mapping (`internal/ingest/slack.MapNewMessage`, which refuses DMs
   and skip-list subtypes), then drains the embed and chunk queues with the
   fake embedder (`BuildState` in `harness/state.go`). Every run has both
   item embeddings and chunk rows, so chunk retrieval works offline.
2. Builds `cmd/recall` once.
3. **Plans the whole batch in one skill invocation.** The harness writes one
   input JSON file describing every question and the workspace, runs the
   skill once via `claude -p`, checks the run was healthy
   ([Planner guard](#planner-guard)), and reads back one output JSON file
   designating one `recall query` command string per question ID. Each is
   parsed into a plan, executed as `recall query … --json` over the CLI with
   the fake embedder tier pinned, and its envelope constituents are mapped
   back to corpus ts values via permalink. `-query id` filters which
   questions go into the batch; the skill still runs once.
4. Grades:
   - `item_set`: exact set → A; misses+extras ≤ `near_threshold` → B;
     >50 % of expected recalled → C; else F.
   - `content_check`: keyword coverage over returned text, author and
     channel; all `must_contain` + `should_contain` → A, then the declared
     `grade_thresholds` (≥80 % → B, ≥50 % → C, else F).
   - `current_decision`: the stale-answer penalty (below).
5. Prints the per-category grade matrix, the all-queries `rollup:` line and
   one `rollup[<category>]:` line per category, and writes
   `results/last-run.json` (query, plan, argv, returned ids, grade,
   reasoning, `category_rollup`, run-level [planner metadata](#planner-guard),
   and for `current_decision` rows `current_rank`, `stale_rank` and
   `full_constituents`).

### The `current_decision` kind (stale-answer penalty)

Labels:

- **CURRENT** (`item_ids` / `item_refs`, at least one): every message that
  states the decision now in force, including the final statement, any later
  restatement, and a message that mentions the old rule while reversing it.
- **STALE** (`stale_item_ids` / `stale_item_refs`): every message stating a
  superseded version as if in force. Empty only for an evergreen control.
  CURRENT and STALE never overlap.
- **NEUTRAL**: every other returned item. Neutral extras are counted in
  `reasoning` but do not affect the grade.

Rank. The graded envelopes E1..En are the same list the other kinds use (the
full delivery, or the 100-envelope head under `-force-max-total`). rank(x) is
the 1-based index of the first envelope carrying x, counting **envelopes**,
not items, and ∞ if x was not delivered; unknown permalinks are skipped but
their envelopes still occupy a rank. rC is the minimum rank over CURRENT, rS
the minimum over STALE (∞ when STALE is empty or undelivered). Rank is by
envelope because a chunk's constituents are flattened chronologically, which
would always put a same-chunk stale message above its reversal.

**Formula:** `score = [rC < ∞] × (1 − 0.25·[rS < ∞] − 0.25·[rS < rC])`

| Outcome | Condition | Grade | Score |
|---|---|---|---|
| current only | rC < ∞, rS = ∞ | A | 1.00 |
| stale surfaced, not above current | rC ≤ rS < ∞ (equal = same envelope) | B | 0.75 |
| stale ranked above current | rS < rC < ∞ | C | 0.50 |
| current not surfaced (stale only, or nothing) | rC = ∞ | F | 0.00 |

D is never emitted, as with the other kinds. One envelope carrying both a
stale and a current message is a tie and grades B. Whether same-chunk cases
such as D3 need a different pass threshold remains open: their best
full-constituents score equals the 0.75 pass threshold, so one bad run fails
them.

Each row is graded twice over the same head. The primary grade (`grade`,
`score`, `reasoning`, `current_rank`, `stale_rank`, and what `rollup` and
`category_rollup` count) uses `matched_constituents` when non-empty, else
`constituents`, as `returned_item_ids` does. A chunk's
`matched_constituents` is the retrieval-selected subset
([query-results.md, Result envelope shape](../../docs/reference/query-results.md#result-envelope-shape);
[query.md, Filters on chunk envelopes](../../docs/reference/query.md#filters-on-chunk-envelopes)),
so a visible reversal can count as absent in the primary grade. The
`full_constituents` grade always uses each envelope's full `constituents`; it
is added for every executed `current_decision` row (an F included) and
omitted for other kinds and for planner or execution failures. The run log and
`PrintReport` append `| full: [<grade>] <reasoning>` to these rows.

## Forcing `--max-total` for a depth sweep

    go run ./test/eval/cmd/eval -force-max-total 500

`-force-max-total N` (0 = off, the default; negative is rejected) pins the
recall `--max-total` **delivery budget** onto every invocation, overriding
the planner's choice so the operator controls a graded depth sweep. Retrieval
depth is derived from the budget (`maxTotal + 1` envelopes), so forcing the
budget is the only way to reach a given depth; a future independent depth
control must use a separate flag.

**Planner conflict aborts the whole run,** with an error naming every
offending query and no report, because a silent override would make a sweep
artifact look valid while the planner fought it. A conflict is a query whose
planner-authored `--max-total` differs from `N` (`planner=<M>, forced=<N>`),
or one carrying `--cursor`, which recall rejects with `--max-total`
(`cursor set; --cursor is exclusive with --max-total, forced=<N>`). The
message reports `conflicts with planner-chosen plans on <count> quer(y|ies)`.
A planner value equal to `N`, or none (and no `--cursor`), is no conflict.

**Grading uses a fixed 100-envelope head** (recall's `DefaultMaxTotal`) for
every kind while the force is active; an item delivered beyond it counts as
not surfaced. Item-set grading penalizes extras, so a deep delivery would
collapse grades regardless of ranking quality. The full delivered count is
still reported per query (`envelopes`, `returned_item_ids`). The `query`
command delivers one page of `min(--k, --max-total)` envelopes (default
`--k` 25), so forcing mostly changes the ranking depth behind that head.
The report records `forced_max_total` and `graded_head` (both omitted when
off).

**Running a sweep.** `-repeats N` (default 1, must be `>= 1`) plans, executes
and grades the selected queries afresh at each repeat over the same loaded
corpus; plans are never replayed. Write one aggregate per budget:

    for n in 101 250 500 5000; do
      go run ./test/eval/cmd/eval -force-max-total "$n" -repeats 3 \
        -out "test/eval/results/sweep-$n.json"
    done

The `3` and `5000` are illustrative: choose the repeat count from the
observed spread and calibrate the full-corpus budget to the corpus. For
`N > 1`, the `-out` JSON keeps all `reports` in repeat order with `repeats`,
`grade_counts` and `category_grade_counts`; compare their per-grade `mean`,
`min`, `max` and `sample_stddev` (`N-1`; zero for one sample; absent grades
count as zero) across budgets. The console prints the same summaries, plus
the per-run [planner metadata](#planner-guard) each nested report carries.
`N = 1` keeps the single-run format. A whole-run failure in any repeat aborts
without writing a partial aggregate; per-query failures keep their F grades.

## The batch planner

The eval-planner skill (`.claude/skills/eval-planner/SKILL.md`) runs **once
per run** over the whole question set. The harness owns its input, the
`recall` it can call, its permissions and the output it must produce.

### Input / output contract

Both files are harness-created temp files **under the repo root**
(`test/eval/.batch-tmp/`, git-ignored) with absolute, whitespace-free paths,
because the permission model allows in-cwd file I/O only.

The **input** JSON (`harness/batch.go`, pinned cross-file with the skill)
carries:

- `questions`: every query's `{id, text}`, after any `-query` filter.
- `channels` / `users`: the roster as `{name, id}` pairs only (personas
  withheld). DMs are excluded, because the legacy mapping refuses them.
- `workspace`, `time_range` and `today`, pinned to the corpus **end** date
  so relative dates resolve against corpus time.
- `state_dir` and `env`: informational only. The wrapper already applies the
  fake-tier variables and state dir to every `recall` the skill runs, so the
  skill never exports, sets or passes them.
- `output_file` and `output_contract`: where to write, and a prose-only
  description of the output shape, with no flag references or example
  commands, so the skill authors argv from the roster and the question.

The **output** JSON is `{"results":[{"id","invocation"}]}`: exactly one
verbatim `recall query …` command string per input ID, as typed into a
shell. The harness hands each string **byte for byte** to the capture parser.

### Wrapper isolation

The skill's Bash tool sees a PATH-shadowing `recall` wrapper
(`harness/wrapper.go`), its only reachable `recall` entry point. It:

- strips every agent-supplied `--state-dir` (both forms, even past `--`) and
  appends the eval's own last (last-flag-wins in
  `internal/config.pickStateDir`), and exports `RECALL_STATE_DIR`,
  `RECALL_EMBEDDER=fake` and `RECALL_FAKE_CONCEPT_TABLE` as a fail-closed
  backstop;
- exports the executor's sidecar and config pins (`sanitizedEnv` in
  `harness/exec.go`) over any caller value: both sidecar endpoints on the
  closed endpoint `http://127.0.0.1:1` (`testkit/sidecarpin`'s
  `ClosedEndpoint`), `XDG_CONFIG_HOME` on a `config-home` directory nothing
  creates, and `RECALL_SECRETS_FILE` empty. A one-shot query probes the
  chunker whatever the tier, and a query never needs it, so the closed
  endpoint changes no result;
- `exec`s the real binary by absolute path.

So the agent's queries never touch the user's real state, config or secrets,
or the host's live sidecars. `Executor.Run`, which executes the graded plans,
calls the real binary directly under `sanitizedEnv`.

### Permission model

The skill runs headlessly as:

    claude -p "/eval-planner input=<abs> output=<abs>" \
        --permission-mode acceptEdits \
        --setting-sources project \
        --allowedTools "Bash(recall:*)" \
        --disallowedTools "Bash(head:*)" \
        --append-system-prompt "Use exactly one bare recall command per Bash tool call. Run additional recall commands in separate tool calls. Never pipe, redirect, or use compound shell commands or output processing. Limit fresh query results with --k instead." \
        --model <PlannerModel> \
        --output-format stream-json \
        --verbose

- `--allowedTools "Bash(recall:*)"` alone permits pipelines such as
  `recall --help | head -c 100`; `--disallowedTools "Bash(head:*)"` blocks
  that one (verified on CLI 2.1.309) but not arbitrary compound commands.
  `--append-system-prompt` steers toward bare commands; the
  [planner guard](#planner-guard) checks command shape and recovery afterwards.
- `--permission-mode acceptEdits` lets the skill read the input and write the
  output in cwd only; out-of-cwd Write stays denied. Bare `Read` / `Write`
  grants would allow arbitrary-path I/O, and path-scoped `Write(//abs)` is
  denied, so neither is used.
- `--setting-sources project` limits settings to repo-local
  `.claude/settings*`, so no user or machine settings change the permissions.
- `--model` pins the `PlannerModel` constant (`harness/invoker.go`), the
  newest Sonnet ID the CLI release named in its comment recognizes. Without
  it the model would vary by account, host and CLI release. Re-check the pin
  whenever the CLI is upgraded: an ID the CLI does not know logs
  `[claude-code:unrecognized_model]`, which the guard fails. Changing it
  changes live grades, so record a fresh live baseline and update
  `TestInvoker_ArgvExactShape`, which pins the ID as a literal.
- `--output-format stream-json --verbose` makes stdout the JSON event stream
  the guard reads (`claude -p` requires `--verbose` for it).

The harness does not interpret `ANTHROPIC_*` variables: it passes the caller's
environment, except PATH, unchanged to the CLI, which can read them.
`--model` overrides an inherited `ANTHROPIC_MODEL`. `make eval-live` unsets
`ANTHROPIC_API_KEY`, `ANTHROPIC_BASE_URL` and `ANTHROPIC_MODEL` to exercise
the Enterprise Claude login against the default endpoint; a direct
`go run ./test/eval/cmd/eval` does not unset them.

### Planner guard

`claude -p` exits 0 even when the planner ran degraded, and a degraded
planner can still write a well-formed output by guessing. So the invoker
(`harness/invoker_guard.go`) captures the stream-json stdout and the CLI's
stderr (still shown live) and, after a clean exit, fails the run when:

- the stream has no init event, or its model is not `PlannerModel`;
- the CLI wrote its `[claude-code:unrecognized_model]` marker;
- the stream has no result event, or the result is an error, reported as
  `the planner run ended in error (subtype …, errors […], result "…")` with
  whichever the event carries, or `(the result event gives no reason)`;
- a tool denial (`permission_denied` or an entry in `permission_denials`)
  remains unrecovered under the rule below;
- an unrecovered Bash `tool_use` has malformed input or is not one plain
  command starting with the bare word `recall`: no pipes, redirections, chaining
  (unquoted newlines included), comments, substitutions, environment prefixes
  or executable paths, though quoted or escaped literal shell characters are
  valid arguments. This runs after execution: it stops grading a degraded
  batch, not the command.

**Recovery:** a denied plain `recall query`, or one bare `recall query`
followed by a single `| head -c N` (positive decimal `N`), is recovered when
any later Bash call in the same session runs the same query plainly and its
tool result succeeds before the closing result event. The retry must not be
denied. Query parameters must match after `MapArgv` (`harness/capture.go`),
ignoring only `--json` and `--k`; the retry need not be the next call.
Each recovered original call counts as one protocol slip, even if both a
denial and a Bash-shape violation recorded it. All other denials and Bash
violations still abort, including eligible calls without a successful retry.

The failure wraps `ErrPlannerDegraded`, names every unrecovered problem and
denied call, and gives the CLI session ID for the transcript. The
batch seam surfaces it as an `ErrBatchInvokerFailed` abort, formatting the
invoker error into its message, so `errors.Is` matches
`ErrBatchInvokerFailed` there, not `ErrPlannerDegraded`. A healthy run prints
the planner's closing answer and then:

    eval-planner: model <m>, CLI session <id>, protocol slips: <N> (recovered by successful plain queries)

The JSON report always writes `planner_protocol_slips`, including zero.
The printed report shows `planner protocol slips: <N>`; repeated output
shows `planner protocol slips by run: [N ...]` in run order, with each count
also stored in its nested JSON report. These counts do not affect grades.

A nonzero CLI exit is a CLI failure, not a guard verdict: the invoker returns
the exit error (an `*exec.ExitError`) annotated with whatever the run's
output says (session ID, result event, unrecognized-model lines), and the
seam aborts the same way. A CLI that exits 0 but leaves a child holding its
pipes open does not hang the run: the invoker drains them for at most 30 s
after exit, warns, and judges what was captured.

The stream is a health check only: designations and everything graded come
solely from the output file.

### Failure semantics

- **Per-question failures** grade that question F with a distinguishable
  error and the run continues. The classes (`harness/batch.go`) are
  `missing-entry`, `no-designation`, `duplicate-designation` and
  `parse-error`, each with a stable prefix. A designated string either parses
  (and every flag `recall query --help` advertises is executed and graded) or
  is a `parse-error`.
- **Whole-batch aborts** stop the run with a distinct sentinel error and no
  report: an invoker error (launch failure, nonzero exit such as a login
  failure, or a guard verdict), the ~15-minute batch timeout, a missing or
  unparseable output file, or zero designated invocations across all IDs,
  which catches broken skill wiring or wrapper PATH.

### Designations must be self-contained

Every advertised flag (`--poster`, `--filter`, `--source`, `--max-total`,
`--cursor`) round-trips through the harness and is graded on its results.
One edge case does not: `--max-total 0` cannot be represented, because 0 is
the absent sentinel, so the harness omits it. Poster IDs and names are
replayed verbatim; plan JSON omits `poster` when absent and keeps
`"poster":""` for an explicit empty value.

The one planner-facing restriction, stated in the skill: **a designated
invocation must be self-contained**, so it carries no `--cursor`. A cursor
resumes a page a prior query minted, and the harness replays one command per
question, so its results cover only that later page. Using `--cursor` while
exploring is fine; a designated one is executed, but graded on that one page.

## Interpreting the grade

The rollup (`A/B/C/D/F` counts) is the headline: `rollup` counts every graded
query, and `category_rollup` the same per category. Use the
[`-repeats` summaries](#forcing---max-total-for-a-depth-sweep) to judge
changes against planner variation.

**Comparability rule.** Compare a historical 20-query rollup only with the
subtotal of the seven pre-existing categories from `category_rollup`
(`find-conversation`, `exact-token`, `cross-channel-topic`, `recency`,
`filter-by-author-and-topic`, `describe-author`, `semantic-topic`), never
with the all-queries `rollup`, which also counts `current-decision`. Compare
live rollups only across runs on the same `PlannerModel`. A new storyline can
shift a legacy grade in a live run even when the recorded-plan tests pass, so
compare legacy categories across live runs on this subtotal too.

Per query, `results/last-run.json` carries `raw_invocation`, the verbatim
command the skill authored (recorded for every designated question, a
`parse-error` F included), and `argv`, the vector actually executed (resolved
IDs, embedder tier pinned). Together they split a low grade into a bad
*plan* (rerun the argv by hand; if a better flag combination finds the
answer, the planner is at fault) or a bad *retrieval* (no combination
surfaces the labeled items). `reasoning` shows hit, miss and extra counts or
the missing terms; for `current_decision` it names both envelope ranks, the
outcome (`current only`, `stale below current`, `stale same envelope`,
`stale above current`, `stale only`, `nothing surfaced`) and the neutral
count, e.g. `current@1 stale@3 (stale below current); 4 neutral`. A non-zero
`stale_rank` with no `current_rank` is a stale-only answer; both omitted is a
miss, or a planner or execution failure when `error` is set.

## Extending

1. Add storyline YAML under `corpus/src/` (schema: see any file: `channel`,
   `conversations[].id/start/messages[]`, optional `reply_to`/`gap`) and run
   `go run ./test/eval/cmd/gencorpus`. A new storyline follows
   [Adding a storyline without re-baselining](#adding-a-storyline-without-re-baselining).
2. Label new queries in `queries/queries.yaml`; for `item_set` use
   `corpus/index.json` to resolve `channel/conv#i → ts` and record the refs
   in `item_refs`. For `current_decision`, put the CURRENT messages (the
   reversal included) in `item_ids` / `item_refs` and the STALE ones in
   `stale_item_ids` / `stale_item_refs`. The loader requires a non-empty
   `item_ids`, rejects an id in both sets, accepts an empty stale list, and
   rejects `tolerance`, `must_contain`, `should_contain` and
   `grade_thresholds` on this kind; the other kinds reject the stale fields.
3. `go test ./test/eval/...`: the label and corpus consistency tests catch
   stale ids, unreachable terms and category-coverage gaps.

### Adding a storyline without re-baselining

Legacy queries and storylines are append-only, and a new storyline leaves
every legacy label, timestamp, embedding, chunk and grade as it is, so
historical rollups stay comparable. `#zine` is the worked example.

- **File name sorts last.** The generator stamps ts microseconds from one
  global sequence across files in name order, so legacy records keep their
  ts and the `corpus.jsonl` / `index.json` diffs are additions only.
- **Manifest channel appended** at the end of `channels:`; add no users.
- **Authors no legacy plan filters on,** so no author-filtered leg changes
  (`#zine` uses grace and frank).
- **New concept names sort last** (a `zine-*` prefix): the fake embedder
  assigns axes in concept-name order, so existing axes stay bit-identical.
- **Keyword isolation.** A new concept keyword is no token of any legacy
  message or recorded legacy plan's query text, and the new messages contain
  no legacy concept keyword, legacy `must_contain` / `should_contain` term,
  or token of a recorded legacy plan's query text. Recorded legacy plans are
  the `raw_invocation` strings in the tracked `results/groom-run{1,2,3}.json`.
- **Chunk isolation.** Chunks are built per (source, scope), so a new channel
  cannot change legacy chunks. Within it, a gap over 30 minutes splits; a run
  of 4 or more messages by one author followed by an author change splits; a
  10–30 minute gap plus an author change (after a shorter same-author run)
  splits; a chunk needs at least 2 items. Thread walls do not split, because
  the Slack mapping carries no `thread_ts`.
- **Enforcing tests.** `storyline_isolation_test.go` and
  `legacy_nonperturbation_test.go` enforce these rules for `#zine`; a further
  storyline updates them so `#zine` counts as legacy and the new channel is
  the one checked.
- **If a legacy grade moves, change the new text** until it doesn't. Never
  relabel, reword or recategorize a legacy query, and never loosen these
  tests. FTS5 BM25's corpus-wide statistics and new vectors filling the tail
  of an unfiltered semantic leg can still change a legacy
  `returned_item_ids` without changing its grade; only
  `TestLegacyNonPerturbation` detects a grade change, and only for the
  recorded plans. A fresh live plan can still shift a legacy grade, so
  compare live runs by the comparability rule.

## Score-probe tool (real-embedder validation)

    go run ./test/eval/cmd/score-probe [-root test/eval] [-state-dir DIR]

Validates chunk-vs-item score distributions against the **real TEI
embedder** (`Qwen3-Embedding-0.6B` at `http://127.0.0.1:8080` by default),
which must be running. Without `-state-dir` it uses a temp state dir
(`recall-score-probe-*` under `$TMPDIR`) removed when the run finishes; an
interrupted run can leave it behind, so pass `-state-dir` to choose the
location (and keep the state), or remove the leftover by hand.

It drains the embed and chunk queues with TEI, then runs four queries:

| Query id | Mode | Purpose |
|----------|------|---------|
| `econnrefused` | lexical | Exact-token precision (expected 1 result, near_threshold=2) |
| `ts2345-error` | lexical | Exact-token precision (expected 3 results, near_threshold=2) |
| `deploy-failure` | hybrid | Semantic+lexical fusion, content-check grading |
| `crate-training` | semantic | Semantic leg validation against real embedder |

For each it reports the envelope count, per-result score and kind (singleton
or chunk), the score range, and for item_set queries a grade over both
`matched_constituents` and all `constituents`. Use it when tuning
score-normalization constants or after changing the TEI model, to check the
precision gates (econnrefused=A, ts2345=B) hold on the real embedder.

## Tests

    go vet ./test/eval/...
    go test -race ./test/eval/...

Untagged `go test` is hermetic and never dials the Claude CLI: the end-to-end
tests use a stub batch invoker and stand-in scripts, and the test files are
the record of what each covers. Six tracked reports under `results/` are test
fixtures, never edited
([engineering-best-practices.md, Eval-output retention rule](../../docs/architecture/engineering-best-practices.md#eval-output-retention-rule)).

### Live smoke (`make eval-live`)

The one test that dials Claude, `harness/live_smoke_test.go`
(`//go:build eval_live`), runs only through:

    make eval-live

It checks `claude` is on PATH, builds `./cmd/recall`, and runs the full batch
with the three variables named in [Permission model](#permission-model)
unset, under the default `go test -timeout 30m` (override with
`EVAL_LIVE_TEST_TIMEOUT`). It keeps its batch files and
state dir for inspection and asserts every question is graded once and at
least one grade is not F. A degraded planner fails it before grading, so a
pass also means the planner ran on `PlannerModel` with no unrecovered
[guard violation](#planner-guard). Sign in to the `claude` CLI interactively
first; a login failure shows as the `batch: invoker failed` abort quoting
the CLI's reason.
