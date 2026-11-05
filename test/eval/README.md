# recall evals

This directory holds two evals: the retrieval eval, which the sections
from "What the corpus is" through "Score-probe tool" describe, and the
name-matching eval, described in
[The name-matching eval](#the-name-matching-eval). "Tests" covers both.

The retrieval eval is a repeatable end-to-end evaluation of recall's
retrieval quality: a realistic Slack-shaped corpus, a hand-labeled
natural-language query set, and a harness that hands the whole batch of
questions to a single repo-local planner skill
(`.claude/skills/eval-planner/`), which designates one `recall query`
invocation per question; the harness then executes each invocation and
grades the results.

The planner is the eval-planner skill and nothing else — there is no
backend selection, availability probe, or fallback, and nothing reads
any `ANTHROPIC_*` environment variable. The skill runs headlessly via
`claude -p` on a pinned model, and the signed-in Enterprise Claude login
is the sole credential path.

## What the corpus is

The "Hobby House" workspace: 1011 hand-authored messages (991
ingestable + 20 DM negative fixtures) across seven channels plus one DM,
spanning six weeks (2026-08-03 → 2026-09-11). Seven users with
distinct voices and one bot (`recall-bot`, Monday digests):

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
dog-recall vs recall-bot, a cooking-metaphor message in #dev-help, a
passing pork mention in #dogs) so retrieval quality is actually
measurable, plus exact-token pivots (`TS2345…`, `connect ECONNREFUSED
127.0.0.1:5432`, "Lardo") for the lexical mode.

`#zine` is the decisions-and-reversals storyline behind the
`current-decision` category: Grace states rules and later supersedes
some of them, so a correct answer must surface the decision in force
rather than an older version. It covers an explicit reversal weeks
after the original, an implicit replacement of an unset default, a
"remember X" retracted minutes later in the same chunk, a value revised
twice, an indirect "never mind" that doesn't name the topic, and an
evergreen control that is never contradicted. The decision matrix
(row → labeled refs → shape) is the header of
[`corpus/src/zine.yaml`](corpus/src/zine.yaml).

Layout:

- `corpus/src/*.yaml` — hand-authored storylines (source of truth)
- `corpus/manifest.yaml` — channels, users, personas, time range
- `corpus/corpus.jsonl` — generated message records (one JSON per line,
  Slack shape: `ts`, `channel_id`, `channel_name`, `channel_kind`,
  `user_id`/`bot_id`, `user_name`, `text`, `thread_ts`, `subtype`,
  `permalink`)
- `corpus/index.json` — `channel/conversation#index → ts` (labeling aid)
- `concepts/concepts.json` — concept table for the deterministic fake
  embedder (RECALL_EMBEDDER=fake); shared by ingest-time embedding and
  query-time embedding so semantic ranking is meaningful offline
- `queries/queries.yaml` — 26 labeled queries
- `gen/`, `harness/`, `cmd/` — generator + harness code

Regenerate after editing storylines:

    go run ./test/eval/cmd/gencorpus

The generator is fully deterministic (fixed gap schedule, sequence-
numbered microseconds), so unchanged sources reproduce `corpus.jsonl`
byte-for-byte; `gen` tests enforce that the committed output is not
stale, and `harness/labels_test.go` re-resolves every labeled ts
against `index.json` so a corpus regeneration that shifts ids fails
loudly with the fix printed.

## How a run works

    go run ./test/eval/cmd/eval

1. Ingests `corpus.jsonl` into a fresh temp state dir through the
   legacy Slack mapping (`internal/ingest/slack.MapNewMessage`, which
   refuses DMs and skip-list subtypes, so the DM fixtures never reach
   results),
   then drains the embed queue and the chunk queue with the fake
   embedder (via `BuildState` in `harness/state.go`). Draining the
   chunk queue is a permanent part of corpus loading — every eval run
   has both item embeddings and chunk rows (FTS + vector) populated,
   so chunk retrieval works offline.
2. Builds `cmd/recall` once.
3. **Plans the whole batch in one skill invocation.** The harness writes
   ONE input JSON file describing every question plus the workspace
   context, runs the `eval-planner` skill once via `claude -p`, checks
   that the planner run was healthy (see "Planner guard" below), and reads
   back ONE output JSON file that designates exactly one `recall query`
   command string per question ID (see "The batch planner" below). Each
   designated command string is parsed into a plan, executed as
   `recall query … --json` (transport: **CLI**) with the fake embedder
   tier pinned, and the returned envelope constituents are mapped back to
   corpus ts values via permalink. The `-query id` flag filters which
   questions go into the batch; the skill still runs exactly once.
4. Grades:
   - `item_set` — exact set → A; misses+extras ≤ `near_threshold` → B;
     >50 % of expected recalled → C; else F.
   - `content_check` — keyword coverage over returned text/author/
     channel; all `must_contain` + `should_contain` → A, then the
     declared `grade_thresholds` (≥80 % → B, ≥50 % → C, else F).
   - `current_decision` — the stale-answer penalty, for a decision that
     was later reversed (see below).
5. Prints the per-category grade matrix, the all-queries `rollup:` line,
   then one `rollup[<category>]:` line per category (sorted, same
   `A=… B=… C=… D=… F=…` layout), and writes `results/last-run.json`
   (query, plan, argv, returned ids, grade, reasoning, plus
   `category_rollup` and, for `current_decision` rows, `current_rank` /
   `stale_rank` and `full_constituents`).

### The `current_decision` kind (stale-answer penalty)

Labels:

- **CURRENT** (`item_ids` / `item_refs`, at least one): every message
  that states the decision now in force — the final statement plus any
  later restatement. A message that mentions the old rule while
  reversing it is CURRENT.
- **STALE** (`stale_item_ids` / `stale_item_refs`): every message that
  states a superseded version as if it were in force — the original,
  restatements before the reversal, intermediate revisions. Empty only
  for an evergreen control. CURRENT and STALE never overlap.
- **NEUTRAL**: every other returned item.

Rank. The graded envelopes E1..En are the same list the other kinds are
graded on (the full delivery, or the fixed 100-envelope head under
`-force-max-total`). Each row is graded twice over that same head:
the primary grade uses `matched_constituents` when non-empty, else
`constituents`, as does `returned_item_ids`; the `full_constituents`
grade always uses each envelope's full `constituents`. Unknown permalinks
are skipped, but their envelopes still occupy a rank. For each selection,
rank(x) is the 1-based index of the first envelope carrying x — it counts
**envelopes**, not items — and is ∞ if x was not delivered. rC is the
minimum rank over CURRENT, rS the minimum over STALE (∞ when STALE is
empty or none of it was delivered).

**Formula:** `score = [rC < ∞] × (1 − 0.25·[rS < ∞] − 0.25·[rS < rC])`

| Outcome | Condition | Grade | Score |
|---|---|---|---|
| current only | rC < ∞, rS = ∞ | A | 1.00 |
| stale surfaced, not above current | rC ≤ rS < ∞ (equal = same envelope) | B | 0.75 |
| stale ranked above current | rS < rC < ∞ | C | 0.50 |
| current not surfaced (stale only, or nothing) | rC = ∞ | F | 0.00 |

- A single envelope carrying both a stale and a current message in the
  selected constituents is a tie and grades B (0.75). Whether same-chunk
  cases such as D3 need a different pass threshold remains open: their
  best full-constituents score equals the unchanged 0.75 pass threshold,
  so one bad run fails them.
- A chunk's `matched_constituents` is the retrieval-selected subset;
  see the [surface semantics](../../docs/reference/query-results.md#result-envelope-shape)
  and [filter rules](../../docs/reference/query.md#filters-on-chunk-envelopes).
  A visible reversal can therefore count as absent in the primary grade
  and present in `full_constituents`. The
  `cd-notes-fact/matched-only-chunk-omits-current-reversal` pin in
  `current_decision_e2e_test.go` pins F versus B: its folded item hits
  retain only the stale message matching all three query terms.
- Neutral extras are counted in `reasoning` but do not affect the
  grade; this kind measures stale versus current, not precision.
- D is never emitted, as with the other kinds.
- Rank is by envelope, not item position, because a chunk's
  constituents are flattened chronologically: item position would
  always put a same-chunk stale message above its reversal.

The primary `grade`, `score`, `reasoning`, `current_rank` and `stale_rank`
retain this matched-first selection. `rollup` and `category_rollup` still
count primary grades; `returned_item_ids`, `item_set` and `content_check`
grading are unchanged. The labels include the stale restatement
`zine/site-rule#1` for `cd-site-push` and the current removal confirmation
`zine/notes-fact#3` for `cd-notes-fact`; label corrections can change grades
even though the primary selection is unchanged.

For every successfully executed `current_decision` row, including an F
for no current hit, the report adds `full_constituents` with `grade`,
`score`, `reasoning`, `current_rank` and `stale_rank` (ranks omitted when
not surfaced). It is omitted for other query kinds and planner or
execution failures. Both the run log and `PrintReport` append
`| full: [<grade>] <reasoning>` to these rows, showing the two grades
side by side.

## Forcing `--max-total` for a depth sweep

    go run ./test/eval/cmd/eval -force-max-total 500

`-force-max-total N` (0 = off, the default) pins the recall `--max-total`
**delivery budget** onto every invocation in the run, overriding the
planner's per-query choice so the operator controls a graded depth sweep.
`N` must be `>= 1` when provided; a negative value is rejected.

The override is deliberately a **budget** force, not a "depth" knob.
Today retrieval depth is derived from the budget (`maxTotal + 1` envelopes;
the ranked item legs go deeper on a chunked store until their hits fold into
that many), so forcing the budget is the only way to reach a given depth;
any future independent depth control must use a separate flag. This flag
keeps meaning exactly "every invocation runs with this `--max-total`".

**Planner conflict aborts the whole run.** Two kinds of plan conflict with an
active force, and either one stops the run with an error naming every
offending query id (and writes no report — a silent override would make a
sweep artifact look valid while the planner was fighting it): (1) a query whose
planner-authored `--max-total` *differs* from `N` (named as
`planner=<M>, forced=<N>`), and (2) a query carrying `--cursor`, because recall
rejects `--cursor` together with `--max-total`, so forcing onto a cursor plan
would grade that query F rather than override cleanly (named as
`cursor set; --cursor is exclusive with --max-total, forced=<N>`). The wrapper
message reports `conflicts with planner-chosen plans on <count> quer(y|ies)`. A
planner value equal to `N`, or no planner `--max-total` at all (and no
`--cursor`), is not a conflict.

**Grading uses a fixed 100-envelope head.** When the override is active the
grader consumes only the first 100 delivered envelopes (pinned to recall's
`DefaultMaxTotal = 100`) for `item_set`, `content_check` and
`current_decision` alike; a `current_decision` item delivered beyond
that head counts as not surfaced. Item-set
grading penalizes extras, so grading a deep delivery (e.g. 500 results)
would collapse grades at every sweep point regardless of ranking quality;
a constant head keeps the graded window from confounding the sweep.
Planner variation still affects grades. The full delivered count is surfaced
per query (`envelopes`, `returned_item_ids`) — only the grader's view is
truncated. In practice the `query` command delivers one page of
`min(--k, --max-total)` envelopes (default `--k` is 25) and the harness
reads that one page, so forcing `--max-total` mostly changes the ranking
depth behind that small head; the 100-envelope ceiling binds only when the
planner authored a large `--k`.

The report records the run's own conditions so a sweep artifact is
self-describing: `forced_max_total` (the value forced, omitted when off)
and `graded_head` (the head size the grader consumed, omitted when off).

**Running a sweep.** Use `-repeats N` (default `1`, must be `>= 1`) to
plan, execute and grade the selected queries afresh at each repeat, sharing
the loaded corpus and state. Plans are never replayed. Write one aggregate
per budget value:

    for n in 101 250 500 5000; do
      go run ./test/eval/cmd/eval -force-max-total "$n" -repeats 3 \
        -out "test/eval/results/sweep-$n.json"
    done

Both `3` repeats and the `5000` full-corpus budget are illustrative. Choose
the repetition count from the observed spread; no fixed count establishes
statistical significance. Calibrate the full-corpus budget to the actual
corpus being evaluated.

For `N > 1`, `-out` JSON retains all individual `reports` in repeat order
and records `repeats`, overall `grade_counts` and `category_grade_counts`.
Compare their per-grade count `mean`, `min`, `max` and `sample_stddev`
across budgets; absent grades count as zero. Sample standard deviation
uses `N-1` (zero for one sample). The console prints the same summaries.
`N = 1` preserves the existing single-run output and report format.
A whole-run failure in any repeat, including a planner conflict, aborts
without writing a partial successful aggregate; per-query failures retain
their existing F grades.

## The batch planner

The eval-planner skill (`.claude/skills/eval-planner/SKILL.md`) is the
sole planner. It runs **once per run**, over the entire question set,
and the harness owns everything around it: the input it reads, the
`recall` it can call, the permissions it runs under, and the output it
must produce.

### Input / output contract

Both files are harness-created temp files that live **under the repo
root** (`test/eval/.batch-tmp/`, git-ignored) with absolute,
whitespace-free paths. The repo-root placement is required by the
permission model below (in-cwd file I/O only).

The **input** JSON (`harness/batch.go`, pinned cross-file with the
skill) carries:

- `questions` — every query's `{id, text}` (already filtered by
  `-query` if that flag was set).
- `channels` / `users` — the workspace roster as `{name, id}` pairs
  (name + ID only; personas/about are deliberately withheld). DMs are
  excluded — the eval loads its corpus through the legacy Slack mapping,
  which refuses DMs, so they never reach results and are never offered
  to the skill.
- `workspace`, `time_range`, and `today` (TODAY is pinned to the corpus
  **end** date so "last week"/"this month" resolve against corpus time,
  not the wall clock).
- `state_dir` and `env` — informational only. `env` holds the fake-tier
  `RECALL_EMBEDDER` / `RECALL_FAKE_CONCEPT_TABLE` values; the `recall`
  wrapper (below) already applies them and the eval state dir to every
  `recall` the skill runs, so the skill never exports, sets or passes
  any of them (an `export` is outside the permission grant).
- `output_file` and `output_contract` — where to write and a prose-only
  description of the output shape (no flag references or example
  commands: the skill authors the argv from the roster and the
  question, not from a cheat sheet).

The **output** JSON is `{"results":[{"id","invocation"}]}`: exactly one
verbatim `recall query …` command string per input question ID, as the
skill would type it into a shell. The harness hands each `invocation`
string **byte-for-byte** to the capture parser — it never tokenizes or
normalizes it first.

### Wrapper isolation

The skill's Bash tool sees a PATH-shadowing `recall` wrapper
(`harness/wrapper.go`), not the user's real binary. The wrapper is the
agent's **sole reachable** `recall` entry point:

- It **strips every agent-supplied `--state-dir`** (both `--state-dir V`
  and `--state-dir=V` forms, uniformly, even past a `--`) and
  **appends the eval's own `--state-dir`** after all surviving args, so
  the LAST `--state-dir` reaching the real binary is the eval's
  (last-flag-wins in `internal/config.pickStateDir`). It also
  unconditionally exports `RECALL_STATE_DIR`, `RECALL_EMBEDDER=fake`,
  and `RECALL_FAKE_CONCEPT_TABLE` as a fail-closed backstop.
- It unconditionally exports the executor's sidecar and config pins
  (`sanitizedEnv` in `harness/exec.go`), overriding any caller value:
  `RECALL_TEI_ENDPOINT` and `RECALL_LLM_ENDPOINT` set to the closed
  endpoint `http://127.0.0.1:1` (`testkit/sidecarpin`'s
  `ClosedEndpoint`, the value of `testkit.ClosedSidecarEndpoint`),
  `XDG_CONFIG_HOME` set to a
  `config-home` directory inside the wrapper's directory that nothing
  creates, and `RECALL_SECRETS_FILE` set to empty. A one-shot
  `recall query` probes the chunker whatever the embedder tier, and an
  unset endpoint falls back to the host's live sidecar; a query never
  needs the chunker, so the closed endpoint changes no result.
- It then `exec`s the real binary by absolute path.

This guarantees the agent's exploratory `recall query …` calls can
never touch the user's real recall state, config or secrets file, or
the host's live sidecars. The harness's own `Executor.Run` path (which
executes the graded plans) calls the real binary **directly** by
absolute path under `sanitizedEnv` and does not go through the
wrapper.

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
  `recall --help | head -c 100`; it does not enforce one plain command.
- `--disallowedTools "Bash(head:*)"` blocks that pipeline (verified on
  CLI 2.1.309), but does not deny arbitrary compound recall commands.
- `--append-system-prompt` reinforces bare-recall instructions while
  preserving the CLI's native system prompt. It steers behavior; the
  [planner guard](#planner-guard) enforces command shape from the raw
  transcript after execution, before grading, independently of permission
  decisions.
- `--permission-mode acceptEdits` (NOT default mode) lets the skill
  **read the input** and **write the output**: in-cwd Read needs no
  grant, and in-cwd Write is auto-accepted under `acceptEdits`. That is
  why both temp files live under the repo root. Out-of-cwd Write remains
  DENIED — the protective posture we want. We deliberately do **not**
  grant bare `Read` / `Write` (that would permit arbitrary-path file
  I/O); path-scoped `Write(//abs)` was probed and returns DENIED, so
  it is not an option.
- `--setting-sources project` scopes to repo-local `.claude/settings*`
  only, so no user- or machine-level settings leak in and change the
  effective permission set.
- `--model` pins the planner model to the `PlannerModel` constant
  (`harness/invoker.go`). Without it the planner would run on whatever
  the CLI defaults to for the signed-in account (`--setting-sources
  project` drops any user-level model setting and the skill declares no
  model), which varies by account, host and CLI release and can be a
  model the installed CLI does not recognize. `PlannerModel` is the
  newest Sonnet ID that the CLI release it was checked against
  recognizes (its comment names that release). That is not necessarily
  the newest Sonnet: a newer ID the CLI does not know makes it log
  `[claude-code:unrecognized_model]`, which the planner guard fails.
  Re-check the pin whenever the CLI is upgraded. The pin keeps live
  grades comparable; changing `PlannerModel` changes them, so record a
  fresh live baseline when you do, and update
  `TestInvoker_ArgvExactShape`, which pins the model ID as a literal.
- `--output-format stream-json --verbose` makes stdout a JSON event
  stream that the planner guard reads after the run (`claude -p`
  requires `--verbose` for stream-json).

The invoker never reads any `ANTHROPIC_*` env var, and `--model` takes
precedence over an inherited `ANTHROPIC_MODEL`. `make eval-live` unsets
`ANTHROPIC_API_KEY`, `ANTHROPIC_BASE_URL` and `ANTHROPIC_MODEL` so the
run exercises the Enterprise Claude login path against the default
endpoint deterministically.

### Planner guard

`claude -p` exits 0 even when the planner ran degraded, and a degraded
planner can still write a well-formed output file: with its
exploration denied it can fall back to guessing designations. So the
invoker checks the run itself (`harness/invoker_guard.go`). It
captures the stream-json stdout and the CLI's stderr (stderr still
reaches the terminal live) and, after a clean exit, fails the run when
any of these holds:

- the stream has no init event, or the init event's model is not
  `PlannerModel`;
- the CLI wrote its `[claude-code:unrecognized_model]` marker, i.e. it
  does not recognize the model it called;
- the stream has no result event (the run was cut short), or the
  result is an error. The CLI gives an error result's reason in the
  result event's `errors` field and may give no result text at all, so
  the failure reads `the planner run ended in error (subtype …, errors
  […], result "…")`, quoting whichever of the three the event carries,
  or `(the result event gives no reason)` when it carries none;
- the permission model denied any tool call (a `permission_denied`
  event or an entry in the result's `permission_denials`). The skill
  only ever needs granted tools, so any denial means the planner strayed
  or could not explore;
- any assistant Bash `tool_use` has malformed input or a command other
  than exactly one plain command starting with the bare word `recall`.
  This rejects pipes, redirections, command chaining (including unquoted
  newlines), comments, substitutions, environment prefixes and executable paths,
  even when the CLI permits them. Quoted or escaped literal shell
  characters remain valid arguments. This check runs after execution;
  it prevents grading a degraded batch, not execution of the command.

The failure is an error wrapping `ErrPlannerDegraded` that names every
problem found, lists each denied call, and gives the CLI session ID,
under which the CLI keeps the run's full transcript. The batch seam
surfaces it as a whole-batch `ErrBatchInvokerFailed` abort; the seam
formats the invoker error into its message rather than wrapping it, so
`errors.Is` matches `ErrBatchInvokerFailed` there, not
`ErrPlannerDegraded`. A healthy run prints the planner's closing answer
and then one line:

    eval-planner: model <PlannerModel>, CLI session <id>, no tool calls denied

A nonzero CLI exit is a CLI failure, not a guard verdict: the invoker
returns the exit error (still an `*exec.ExitError`, never
`ErrPlannerDegraded`), and the seam surfaces it as the same
`ErrBatchInvokerFailed` abort. The CLI reports login, entitlement and
execution failures in its result event's `errors` field, so the
invoker annotates the exit error with what the run's output says:

- the CLI session ID;
- the result event's subtype, `errors` and result text, or, when the
  CLI wrote no result event, a note saying so that points at the CLI's
  stderr (already on the terminal);
- any unrecognized-model marker lines.

A launch failure, or a CLI killed before it wrote anything, leaves
nothing to add, so the invoker returns the bare error.

A CLI that exits 0 but leaves a child process holding its stdout or
stderr open does not hang the run or fail it. The invoker drains the
pipes for at most 30 s after the CLI exits (a drain bound, not a run
timeout; the seam owns the batch deadline), then prints a warning,
ignores any later output, and treats the run as a clean exit, so the
guard judges what was captured.

The event stream is a health check only. The batch result still comes
solely from the output file: the harness reads no designations, and
nothing it grades, from the stream.

### Failure semantics

There are two failure tiers:

- **Per-question failures** grade that question F with a distinguishable
  error string and the run **continues** — a bad plan shows up in the
  matrix rather than aborting. The classes (`harness/batch.go`) are
  `missing-entry`, `no-designation`, `duplicate-designation`, and
  `parse-error`, each with a stable error prefix. Capture classification
  is two-way: a designated string either parses cleanly (OK) or is a
  `parse-error` — every flag `recall query --help` advertises is
  executed and graded on its results, so there is no separate "used a
  real flag we don't score" class.
- **Whole-batch aborts** stop the run with a distinct sentinel error and
  no report — invoker error (a CLI that failed to launch or exited
  nonzero, such as a login failure, or a degraded planner run caught by
  the planner guard), timeout (the ~15-min whole-batch deadline), output
  file missing, output unparseable, or **zero designated invocations
  across all IDs**. A headless `claude -p` can exit 0 even when the
  permission set denied every meaningful tool call, so a clean exit
  alone proves nothing. The [planner guard](#planner-guard) checks the
  run even when it wrote a valid output file; the output-missing and
  zero-designation aborts catch a planner that produced no usable output
  (broken skill wiring or wrapper PATH).

### Designations must be self-contained

Every flag `recall query --help` advertises is legitimate in a
designated invocation — `--poster`, `--filter`, `--source`, `--max-total`, and
`--cursor` all round-trip through the harness, execute, and are graded
on their results. (One edge case does not round-trip: an explicit
`--max-total 0` cannot be represented, because 0 is the absent sentinel
for that field — the harness omits `--max-total` entirely when the value
is zero.) Poster IDs and names are replayed verbatim without roster
resolution. Plan JSON omits `poster` when absent and retains `"poster":""`
for an explicit empty value, which is replayed for CLI validation.

The one planner-facing restriction is a methodology
constraint, not a flag ban: **a designated invocation must be
self-contained.** In particular, the skill is told not to designate an
invocation carrying `--cursor`.

The rationale: a cursor is a resume token minted by a PRIOR page of a
query. The harness replays exactly one command line per question, so a
designated `--cursor` invocation depends on state that lives outside the
designation — the earlier page that minted the token. Its results
therefore cover only that later page, and cannot represent the full
answer to the question. Using `--cursor` during Step-3 exploration is
fine and unpenalized; the harness executes it (no automatic F), but the
grade will reflect only
what that single page returns. This restriction is stated in the
eval-planner skill so compliance is possible; it is not a hidden trap.

## Interpreting the grade

The rollup (`A/B/C/D/F` counts) is the headline. `rollup` counts every
graded query in the run; `category_rollup` holds the same counts per
category (category → grade → count). Use the
[`-repeats` summaries](#forcing---max-total-for-a-depth-sweep) to judge
changes against planner variation.

**Comparability rule.** Compare a historical 20-query rollup only with
the subtotal of the seven pre-existing categories taken from
`category_rollup` — `find-conversation`, `exact-token`,
`cross-channel-topic`, `recency`, `filter-by-author-and-topic`,
`describe-author`, `semantic-topic` — never with the all-queries
`rollup`, which also counts `current-decision` queries. Compare live
rollups only across runs on the same planner model (`PlannerModel`,
see "Permission model"). A new storyline
can shift a legacy grade in a live run even when the recorded-plan
tests pass (see "Adding a storyline without re-baselining"), so compare
legacy categories across live runs on this subtotal too.

Per query, the JSON
report (`results/last-run.json`) carries two views of the invocation:

- `raw_invocation` — the verbatim command string the **skill authored**
  (IDs or names exactly as it typed them, pre-resolution). Recorded for
  every question that had a designation, including F rows from
  `parse-error`.
- `argv` — the **harness-rendered** argument vector actually executed
  (the plan resolved to channel/author IDs, embedder tier pinned).

Having both separates a low grade into two failure classes: a bad
*plan* (rerun the argv by hand — if a better flag combination finds the
answer, the planner is at fault; compare `raw_invocation` to see what
the skill intended) or a bad *retrieval* (no flag combination surfaces
the labeled items). `reasoning` shows hit/miss/extra counts or the
missing terms; for `current_decision` it names both envelope ranks, the
outcome and the neutral count, e.g.
`current@1 stale@3 (stale below current); 4 neutral` or
`current absent stale@2 (stale only); 0 neutral`. The outcome is one of
`current only`, `stale below current`, `stale same envelope`,
`stale above current`, `stale only`, `nothing surfaced`.

`current_rank` / `stale_rank` carry rC / rS for `current_decision` rows
(omitted when not surfaced or not applicable). They split an F in two:
a non-zero `stale_rank` is a stale-only answer (the pipeline found the
superseded decision but not the reversal); both omitted is a miss, or a
planner/execution failure when `error` is set.

## Extending

1. Add storyline YAML under `corpus/src/` (schema: see any file —
   `channel`, `conversations[].id/start/messages[]`, optional
   `reply_to`/`gap`), run `go run ./test/eval/cmd/gencorpus`. A new
   storyline must follow "Adding a storyline without re-baselining"
   below.
2. Label new queries in `queries/queries.yaml`; for `item_set` use
   `corpus/index.json` to resolve `channel/conv#i → ts` and record the
   refs in `item_refs`. For `current_decision`, put the CURRENT
   messages (including the reversal message itself) in `item_ids` /
   `item_refs` and the STALE messages in `stale_item_ids` /
   `stale_item_refs`. The loader requires a non-empty `item_ids`,
   rejects an id listed in both sets, accepts an empty stale list (the
   evergreen control), and rejects `tolerance`, `must_contain`,
   `should_contain` and `grade_thresholds` on this kind; `item_set` and
   `content_check` reject the stale fields.
3. `go test ./test/eval/...` — the label/corpus consistency tests
   catch stale ids, unreachable terms, and category-coverage gaps.

### Adding a storyline without re-baselining

Legacy queries and storylines are append-only, and a new storyline must
leave every legacy label, timestamp, embedding, chunk and grade as it
is, so historical rollups stay comparable. `#zine` is the worked
example.

- **File name sorts last.** The generator sorts source files by name
  and stamps ts microseconds from one global sequence across files, so
  the new file must sort after every existing one. Legacy records then
  keep their ts and the `corpus.jsonl` / `index.json` diffs are
  additions only.
- **Manifest channel appended.** Add the channel at the end of
  `channels:` so the planner roster stays legacy-first; add no users.
- **Authors no legacy plan filters on.** Post only as users that no
  legacy query or recorded legacy plan filters by author, so no
  author-filtered leg (item or chunk) changes (`#zine` uses grace and
  frank).
- **New concept names sort last.** The fake embedder assigns axes in
  concept-name order, so new names must sort after every existing name
  (e.g. a `zine-*` prefix); the existing axes then stay bit-identical.
- **Keyword isolation.** A new concept keyword must not be a token of
  any legacy message or of any recorded legacy plan's query text. The
  new messages must not contain a legacy concept keyword, a legacy
  `must_contain` / `should_contain` term, or a token of a recorded
  legacy plan's query text. "Recorded legacy plans" are the
  `raw_invocation` strings in the tracked
  `results/groom-run{1,2,3}.json` reports.
- **Chunk isolation.** Chunks are built per (source, scope), so a new
  channel cannot change legacy chunks. Within the new channel, co-delivery
  is controlled by the chunker's rules: a gap over 30 minutes splits; a
  run of 4 or more messages by one author followed by an author change
  splits; a 10–30 minute gap plus an author change (after a same-author
  run shorter than 4) also splits; a chunk needs at least 2 items.
  Thread walls do not split chunks in this pipeline (the Slack mapping
  carries no `thread_ts`).
- **Enforcing tests.** The storyline tests listed under "Tests" enforce
  these rules for `#zine`; a further storyline updates them so `#zine`
  counts as legacy and the new channel is the one checked.
- **If a legacy grade moves, change the new text.** Reword or shorten the
  new storyline until it doesn't. Never relabel, reword or recategorize a
  legacy query, and never loosen these tests. Vocabulary rules cannot
  remove two effects — FTS5 BM25 corpus-wide statistics, and new vectors
  filling the tail of a semantic leg that no author filter restricts
  (plans without `--author`) — so the new storyline can change a legacy
  `returned_item_ids` without changing its grade; only
  `TestLegacyNonPerturbation` detects a grade change. That holds for the recorded plans only. A fresh live plan can
  still shift a legacy grade — e.g. an unfiltered plan whose query text
  shares a token with the new messages — so compare legacy categories
  across live runs per the Comparability rule in "Interpreting the
  grade".

## Score-probe tool (real-embedder validation)

    go run ./test/eval/cmd/score-probe [-root test/eval] [-state-dir DIR]

Validates chunk-vs-item score distributions against the **real TEI embedder**
(`Qwen3-Embedding-0.6B` at `http://127.0.0.1:8080` by default). Requires a
live TEI sidecar. Without `-state-dir` it uses a temp state dir
(`recall-score-probe-*` under `$TMPDIR`) that is removed when the run
finishes, successfully or with an error. An interrupted run (Ctrl-C) can
leave it behind — pass `-state-dir` to control the location (and keep the
state for inspection), or remove the leftover dir manually.

The probe runs four mandatory queries that cover lexical, hybrid, and semantic
retrieval legs:

| Query id | Mode | Purpose |
|----------|------|---------|
| `econnrefused` | lexical | Exact-token precision (expected 1 result, near_threshold=2) |
| `ts2345-error` | lexical | Exact-token precision (expected 3 results, near_threshold=2) |
| `deploy-failure` | hybrid | Semantic+lexical fusion, content-check grading |
| `crate-training` | semantic | Semantic leg validation against real embedder |

For each query it reports: total envelopes returned, per-result score and kind
(singleton vs chunk), score range, and for item_set queries a grade verdict via
both `matched_constituents` and all `constituents`. The probe drains both the
embed queue and the chunk queue with TEI before querying, so scores reflect
the real embedder's representations.

Use this tool when tuning score-normalization constants or after changing the
TEI model to verify that the precision gates (econnrefused=A, ts2345=B) hold
against the real-embedder signal.

## The name-matching eval

Measures poster name lookup: how well the name matcher
([docs/architecture/name-matching.md](../../docs/architecture/name-matching.md))
finds the one poster a misspelled, nicknamed or partial name refers to.
It runs over a committed labeled set. The phonetic+fuzzy arm runs
offline; the opt-in embedding arm needs the live embedding sidecar.

The set lives in `test/eval/names/`:

| file | contents |
|------|----------|
| `posters.yaml` | posters, each with a placeholder ID and its names; every name part records its source |
| `queries.yaml` | labeled queries, each with a category, exactly one label (the correct poster's ID) and a source |
| `provenance.yaml` | the provenance record: sources, licences, retrieval dates, selection rules, category definitions, the overlap rule, rejected sources, and the recorded per-category counts and shortfall |
| `names.go` | the loader (package `names`), which embeds the three files and validates them |

### Categories and targets

Every query is in one of four categories, in this fixed order:

- **sound-alike** — a different registered given-name spelling with an
  identical recorded pronunciation ("Jonn" for "John"). An abbreviation
  the pronouncing dictionary reads as the full name counts ("Wm" for
  "William").
- **transposition** — a registered given-name spelling equal to the
  poster's given name with one pair of adjacent letters swapped.
- **nickname** — a listed nickname for the given name that is not a
  leading part of it ("Bob" for "Robert", "Liz" for "Elizabeth").
- **partial-name** — a listed nickname that is a leading part (proper
  prefix) of the given name.

The project examples ("mycc" for "Mike" as a sound-alike, "Bob" for
"Robert" and "Liz" for "Elizabeth" as nicknames) are in their
categories by explicit designation, independent of these selection rules. The
record holds the exact definitions and the overlap rule that places a
query fitting two categories. The targets are at least 100
queries overall and at least 15 per category. The actual counts and any
shortfall are in the `counts` section of
[`names/provenance.yaml`](names/provenance.yaml); a shortfall is
recorded, never filled.

### Real-world data only

Every entry comes from a permissively licensed public source recorded
in the provenance record (URL, licence, licence URL, retrieval date,
selection method, attribution): US given names from the CC0 `babynames`
package of US Social Security Administration data, 2010 US Census
surnames (public domain), the carltonnorthern/nicknames list
(Apache-2.0) and the CMU Pronouncing Dictionary (BSD-2-Clause). The
licence policy accepts public domain, CC0, MIT, BSD, Apache-2.0, CC BY
and OGL v3 with attribution recorded, and excludes share-alike,
non-commercial and research-only terms; sources considered and refused
are listed in the record with the reason.

Nothing is synthesized to fill a gap, and no entry is generated or
chosen by the matcher's edit, phonetic or n-gram operations: every
entry the recorded selection rules yield is kept. The last rule is a
deterministic cap: per category, targets are visited in common-name
rank order, each target with an eligible candidate contributes one
query (the candidate with the most SSA births), and a category stops
after 30 targets. The project examples sit outside the cap. The `cap` rule
in [`names/provenance.yaml`](names/provenance.yaml) records, per
category, the uncapped eligible entries and the targets that have one.

The only entries not taken from a public source are the three project
examples and the given names of the "Mike" and "Mick" posters, which
carry the `project-examples` source with kind `project-example` and license
`project-internal`. A query with that source is marked as a project example.

### Labeling rules

- Each query has exactly one correct poster, and no query equals (after
  the matcher's normalization) a name or name token of any other
  poster.
- Distractor posters, which no query labels, are present: for example
  "Mick", a sound-alike of "Mike".
- Names are ordinary given names and surnames; poster IDs are
  placeholders on the instance `work`.

### What the loader checks

Loading the set reports every violation at once, each naming the file
and entry. It rejects:

- a query with zero or several labels, or a label naming no poster;
- an ambiguous label: a query that equals, after normalization, a whole
  name or name token of a poster other than its label;
- a query or name part with no source, a source absent from the record,
  or a source whose `feeds` list does not cover the entry's category
  (or poster names);
- a provenance source missing a title, URL, licence, licence URL,
  retrieval date, `feeds` or selection method, or with a licence outside
  the policy;
- an unknown category;
- recorded targets, counts or shortfall that disagree with the data;
- a structurally invalid set (unknown field, missing or duplicate ID,
  empty text, malformed poster ID, duplicate query text).

It reports the per-category counts and shortfall against the targets;
a shortfall is reported, never rejected.

### Extending the set

1. Add a real entry: a poster to `names/posters.yaml` or a query to
   `names/queries.yaml`, taken from a recorded source by the recorded
   selection rules, with its source ID set. A new source gets a full
   entry in the record's `sources` list and must be within the licence
   policy; a changed rule is updated in `selection_rules`.
2. Update the `counts` section of the record to match the data.
3. `go test ./test/eval/names/` — the loader tests and the committed-set
   integrity tests (listed under "Tests") catch a malformed addition.

### Running the eval

From the repository root:

    go run ./test/eval/cmd/name-eval

This runs the phonetic+fuzzy arm over the committed set and prints the
results JSON to stdout. It is offline: it needs no sidecar and no state
directory, and dials nothing. It reads the recall commit and the
working-tree state with git, so it must run inside the repository; run
outside one, it exits with an error.

Flags:

| flag | effect |
|------|--------|
| `-embedding` | also runs the embedding arm, then the adoption-bar verdict |
| `-tei-endpoint URL` | the embedder for `-embedding`; without `-embedding` it is an error. If unset, `RECALL_TEI_ENDPOINT` is used, else `http://127.0.0.1:8080`. The endpoint must be loopback |
| `-out PATH` | also writes the results to `PATH`, which must not exist |
| `-per-query` | adds each query's candidate lists to the results |

Positional arguments are rejected. Any error prints `name-eval: <message>`
on stderr and exits 1.

The command is outside every `go test` tier: `go test ./...`,
`make release-validate` and `make eval-live` never make an eval run
with it. Its `main_test.go` checks the command's wiring in-process,
never against a real embedder (see "Tests"). Only the
embedding arm needs the live GPU embedding sidecar. With `-embedding`
the command first probes the embedder, and records the model it reports.
If the probe fails, the command stops before either arm runs. The
embedder is used as a client only: names and queries are embedded in
memory in sequential batches, and no recall state, store or embeddings
table is opened.

**Output.** The results JSON always goes to stdout. With `-out` the same
bytes go to the file as well, written last. The path is checked before
any arm runs: an existing file, or a missing directory, is refused. The
command never overwrites a file, and when anything fails it leaves no
file. Without `-out` it writes nothing. It never creates a temp
directory.

### The arms

- **Phonetic+fuzzy** — the shipping matcher's in-memory ranking entry
  point (`namematch.Rank`, the one core lookup uses) in fuzzy mode, over
  the set's posters. Every name is current and equally recent. Each
  query keeps the matcher's complete, unpaged list in its order.
- **Embedding, default variant** — the phonetic+fuzzy list first,
  unchanged, then the embedding-only neighbours appended: posters not
  already in that list whose similarity is at or above the threshold,
  by similarity descending, poster ID breaking ties. A poster's
  similarity to a query is the cosine of the query's vector with its
  best-matching name's vector. Texts are embedded raw, with no
  instruction or prompt prefix on either side — every poster name in
  its full display form and every query as written — the way recall's
  own embedder client sends its queries and chunks.

**The threshold is fixed without labels.** Its only inputs are the
query–poster similarities and the length of each query's phonetic+fuzzy
list. The candidate thresholds are the distinct observed similarity
values. At a threshold, a query's neighbours are all posters at or above
it, counted before de-duplication: posters already in the phonetic+fuzzy
list count. The threshold chosen is the one whose neighbour total over
all queries equals the phonetic+fuzzy candidate total. When no candidate
matches exactly, it is the highest one whose total is at least the
phonetic+fuzzy total. The comparison is on integer totals, so equal
averages per query are compared exactly. The results record the
threshold, whether it matched exactly (`exact`) or not
(`highest-at-least`), the method in words, and the target and achieved
totals and per-query means. If no observed value qualifies, the arm
fails and no results are written.

### Metrics

Each arm reports one row per category, in the fixed category order, and
an overall row over all queries. The overall row is computed from the
totals, not as a mean of the category rates.

- **top-5 hit rate** — the share of queries whose labeled poster is
  among the first 5 candidates.
- **wrong-person rate** — the mean, over queries, of the number of
  candidates that are not the labeled poster, wherever they rank. Every
  candidate counts, before or after the correct poster.
- **mean candidates per query** — the arm's candidate count divided by
  the queries.

Each row also carries the integer totals behind the rates (`queries`,
`top5_hits`, `wrong_person_candidates`, `candidates`). A category with
no queries reports `queries: 0` and `null` for every rate.

Runs are deterministic: the same set and code (and, for the embedding
arm, the same vectors) give identical results everywhere except the
`run` object. To compare two runs, drop `run`, for example with
`jq 'del(.run)'`.

**Adoption bar.** When both arms run, the verdict applies the
bar to the overall rows. The bar is met only if the embedding arm
raises the overall top-5 hit rate by at least 5 percentage points over
phonetic+fuzzy and does not raise the overall wrong-person rate. The
decision is made on the integer totals: the top-5 part holds when
100 × (hits gained) ≥ 5 × (queries), and the wrong-person part holds
when the wrong-person total is not higher. The reported deltas are for
reading only.

### The results JSON

Top-level fields, in order:

| field | contents |
|-------|----------|
| `schema` | the results schema version |
| `run` | `commit`, `dirty` (tracked files modified) and `started_at`; the only part that differs between identical runs |
| `set` | `content_hash` of the three set files, and `counts`: the loader's per-category and overall counts, targets and shortfall |
| `phonetic_fuzzy` | `categories` and `overall` metric rows |
| `embedding` | `null` unless `-embedding`; otherwise `variant`, `embedder` (`model_id`, `dim`), the `threshold` record, and `categories` and `overall` metric rows |
| `verdict` | `null` unless both arms ran; otherwise the bar `rule`, `top5_delta_points`, `wrong_person_rate_delta`, `top5_met`, `wrong_person_met` and `met` |
| `per_query` | only with `-per-query`: per query its `id`, `category`, `text`, `label`, the `phonetic_fuzzy` list, and `embedding_appended` (what the embedding arm appended; `null` when that arm did not run) |

Each candidate is `poster_id`, `name` (the name it was found by), `score`
and `kind` (the matcher's match kind, or `embedding` for an appended
neighbour).

**Retention.** Commit only reports read by tests as fixtures. Other runs,
including adoption comparisons, stay outside version control; output in
`results/` is ignored by default. Follow the
[Eval-output retention rule](../../docs/architecture/engineering-best-practices.md#eval-output-retention-rule).

The recorded embedding comparison and the adoption decision are summarized in
[name-matching.md §10](../../docs/architecture/name-matching.md#10-embedding-arm-decision).

## Tests

    go vet ./test/eval/...
    go test -race ./test/eval/...

Untagged `go test` is hermetic and **Claude-free**: it never dials the
Claude CLI. `harness/e2e_test.go` runs the full pipeline (real corpus,
real CLI) with a **stub batch invoker** that supplies fixed
`{id, invocation}` entries in place of the skill, and asserts DM decoys
("pork chops" in the DM) never surface. Per-query expected grades are
pinned (econnrefused = A, dana-latest = A, crate-training = A,
deploy-failure = A, ts2345 = B) with chunks enabled. Hermetic seam
correlation and failure classes live in `batch_test.go`; the invoker's
command shape is asserted in `invoker_test.go` without launching
`claude`, and `TestInvoker_ArgvExactShape` pins the exact argv,
including the `--model` ID and the stream-json flags.
`invoker_guard_test.go` covers the planner guard on canned stream-json
transcripts (wrong or unrecognized model, missing or error result,
denials, invalid Bash commands or inputs), how an error result's
`errors` field is rendered (`TestResultErrors`), how a failed CLI's exit
error is annotated (`TestPlannerRunError`) and which run errors count as a pipe-drain
overrun (`TestPipeDrainOverrun`). `TestInvoke_PlannerGuard` runs
`Invoke` end to end against a stand-in shell script in place of the
CLI: a degraded run, a healthy run, a nonzero exit, a login failure
whose exit error carries the CLI's reason, and a child left holding the
pipes after a healthy or a degraded exit 0. None of it dials Claude.

Six tracked reports under `results/` are test fixtures; which tests
read them, and the rule that they are never edited, is in
[Eval-output retention rule](../../docs/architecture/engineering-best-practices.md#eval-output-retention-rule).

Grader and report coverage:

- `grade_test.go` — every branch of `GradeCurrentDecision` (including
  envelope ranks, the same-envelope tie, the empty-stale control and
  neutral extras), alongside the `item_set` / `content_check` cases.
- `queries_test.go` — loader validation per expected kind, including
  every `current_decision` rejection and stale fields on the other
  kinds.
- `golden_regrade_test.go` — `TestGoldenLegacyItemSetRegrade`
  strictly decodes the fixture reports and re-grades their `item_set`
  rows to the recorded grade, score and reasoning.
- `current_decision_run_test.go` — envelope ranks (`current_rank` /
  `stale_rank`) and both constituent grades over synthetic chunk and
  singleton envelopes, with a `ReturnedItemIDs` / `Envelopes`
  check in the same test, and the fixed head under `-force-max-total`.
- `report_rollup_test.go` — `TestReportRollup_RunAll` with
  `CategoryRollup`, `JSONShape`, `GradeLines` and `PrintReport` subtests:
  `category_rollup` and `full_constituents` in the report JSON, the
  per-category print lines and the full-grade suffix.

Storyline and `current-decision` coverage (the tests in
`isolation_test.go` are separate: they cover the `recall` wrapper's
state-dir and environment isolation, not storylines):

- `storyline_isolation_test.go` — `TestStorylineIsolation*`: static
  checks that `#zine` concept names sort after the legacy ones, every
  legacy message and recorded legacy plan text embeds bit-identically
  with and without the new concepts, the vocabulary rules hold, and the
  channel placement rules hold. Runs under `-short`.
- `legacy_nonperturbation_test.go` — `TestLegacyNonPerturbation`:
  replays the recorded legacy plans through the stub batch invoker in
  two states — the committed corpus and concepts, and the pre-`#zine`
  setup (corpus without `#zine`, concepts restricted to the
  pre-existing ones) — and requires identical grade and score per row;
  `returned_item_ids` differences are logged, not asserted. Skipped
  under `-short`.
- `gen/gen_test.go` — `TestLegacyStorylinesRegenerateToCorpusMinusZine`:
  generating from the legacy storyline files alone reproduces the
  committed corpus and index with the `#zine` records removed.
- `labels_test.go` — `TestLabelsCurrentDecisionShape`: every
  `current-decision` label is a `#zine` message, STALE precedes CURRENT
  per query, and exactly one query (the control) has no STALE labels.
- `current_decision_e2e_test.go` — `TestEndToEndCurrentDecisionPins`:
  fixed invocations on the real corpus produce A, B (including the
  same-chunk tie), C and F for `current-decision` queries. The
  `cd-notes-fact/matched-only-chunk-omits-current-reversal` pin replays a
  recorded invocation and pins primary F versus full-constituents B
  (see "The `current_decision` kind"). The restated-stale-rule and
  confirmed-removal pins cover the two corrected labels. Skipped
  under `-short`.

Name-matching eval set coverage (package `test/eval/names`):

- `loader_test.go` — `TestLoaderRejectsInvalidSets`,
  `TestLoaderAcceptsNearMisses` and `TestLoaderCountsAndShortfall`:
  every loader rejection class, each naming its file and entry, near
  misses that must load, and the per-category counts and shortfall, all
  on synthetic sets built by `synthset_test.go`.
- `integrity_test.go` — `TestIntegrity*`: the committed set loads with
  all four categories in order; exactly the three project examples are
  marked, in their categories; the "Mick" distractor exists and no query
  labels it; no label is ambiguous; poster names hold nothing ID-shaped
  and poster IDs are placeholders. `TestIntegrityCapRule` requires the
  record's `cap` rule to carry its `uncapped` rows and checks each
  category's count of corpus-sourced queries equals its
  targets with an entry, capped at 30. `go test -v -run TestIntegrity
  ./test/eval/names/` logs the counts and shortfall; it never asserts a
  target is met.
- `metrics_test.go` — `TestEvaluate*`, `TestBarVerdict*`,
  `TestResultsJSONShape` and `TestBuildResultsAborts`: the metric rules
  (top-5 cut, wrong-person counting wherever the candidate ranks, the
  overall row from totals, `null` rates for an empty category) and their
  rejections, the bar verdict at its boundaries, and the results JSON
  shape, on synthetic sets with stub arms.
- `embedding_test.go` — `TestCalibrateThreshold*`,
  `TestComposeEmbeddingLists*` and `TestRunEmbeddingArm*`: the threshold
  rule (exact and highest-at-least matches, observed values only) and
  its rejections, the default variant's list composition, and the whole
  arm with fake embedders: neighbours counted before de-duplication,
  the threshold independent of the labels, zero vectors, and aborting
  with no result on an embedder failure or a bad vector.
- `phonetic_offline_test.go` — `TestPhoneticFuzzyArmOfflineOnCommittedSet`:
  the untagged offline run of the phonetic+fuzzy arm on the committed
  set. It needs no sidecar: the embedder endpoint points at an address
  nothing can listen on. It writes only under its temp dir. It asserts
  every category row and the overall row carry the loader's counts and
  both rates, the embedding arm and verdict are `null`, two runs are
  identical outside `run` (per-query lists included), and the file
  listing of `results/` is unchanged.
  `TestPhoneticFuzzyArmOfflineZeroEntryCategory` drops one category's
  queries from the loaded set in memory and checks the real arm reports
  that category with a query count of zero and `null` rates, while the
  other categories and the overall row stay numeric.
- `synthset_test.go` also provides the stub-arm helper the metrics and
  embedding tests use.
- `cmd/name-eval/main_test.go` — `TestRun_*`: the command's wiring. The
  default run is phonetic+fuzzy only, on stdout, with no embedder
  request and no files written. It also covers `-per-query`; `-out`
  writing the same bytes as stdout; refusal of an existing file, a
  missing directory, positional arguments, bad flags, a non-loopback
  endpoint and `-tei-endpoint` without `-embedding`; `-h`; failure outside a repository; an embedding run
  against `testkit.StartFakeTEIServer`; an unreachable endpoint
  failing before either arm; and an embedder that passes the probe but
  then answers HTTP 500, failing the run in the embedding arm with
  nothing on stdout and no results file
  (`TestRun_EmbeddingFailsAfterProbe`). Each case checks that `$TMPDIR` stays
  empty.
- `testkit/name_eval_constants.go` holds the names these tests compare
  against, registered in the no-corpus-literals deny-set in
  `testkit/lint_test.go`, so no test types a real name.

### Live smoke (`make eval-live`)

The one live end-to-end test that actually dials Claude is
`harness/live_smoke_test.go`, gated behind `//go:build eval_live`. It is
reachable only through the make target:

    make eval-live

which probes for `claude` on PATH, builds `./cmd/recall`, then runs the
`eval_live`-tagged smoke with `ANTHROPIC_API_KEY`, `ANTHROPIC_BASE_URL`
and `ANTHROPIC_MODEL` unset (`env -u`) so the Enterprise Claude login
path is exercised deterministically. It runs the full batch under the
~15-minute budget (default `go test -timeout 30m`, override via
`EVAL_LIVE_TEST_TIMEOUT`), retains its batch input/output and state-dir
artifacts for inspection, and asserts coverage (every question graded
exactly once) plus a liveness floor of at least one non-F grade. A
degraded planner run fails the smoke before any grading (see "Planner
guard"), so a passing `make eval-live` also means the planner ran on
`PlannerModel` with no tool call denied; the healthy-run line in the
log names the model and the CLI session. The `claude` CLI must be
interactively authenticated first; there is no cheap headless auth
check, so a login failure surfaces at run time as the whole-batch
`batch: invoker failed` abort, whose message quotes the reason the CLI
gives in its result event (see "Planner guard").

> Removed: earlier revisions selected a planner backend via a `-planner
> auto|anthropic|llama` flag (Anthropic Messages API vs a local
> llama-server), tested against an httptest Anthropic stand-in. That
> selection surface, the `ANTHROPIC_*` dependency, and the shared system
> prompt are all gone — the eval-planner skill is the only planner. The
> `-query` flag survives as the batch-composition filter.
