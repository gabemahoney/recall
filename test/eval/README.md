# recall retrieval eval

A repeatable end-to-end evaluation of recall's retrieval quality: a
realistic Slack-shaped corpus, a hand-labeled natural-language query
set, and a harness that has an LLM plan each query as a `recall query`
invocation, executes it, and grades the results.

## What the corpus is

The "Hobby House" workspace: 956 hand-authored messages (936
ingestable + 20 DM negative fixtures) across six channels plus one DM,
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
| DM          | never ingested — proves DM content can't leak into results            |

Deliberate ambiguity is planted (three unrelated "pizza" conversations,
dog-recall vs recall-bot, a cooking-metaphor message in #dev-help, a
passing pork mention in #dogs) so retrieval quality is actually
measurable, plus exact-token pivots (`TS2345…`, `connect ECONNREFUSED
127.0.0.1:5432`, "Lardo") for the lexical mode.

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
- `queries/queries.yaml` — 20 labeled queries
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
   production Slack mapping (`internal/ingest/slack.MapNewMessage` —
   DMs and skip-list subtypes are refused exactly as in production),
   then drains the embed queue and the chunk queue with the fake
   embedder (via `BuildState` in `harness/state.go`). Draining the
   chunk queue is a permanent part of corpus loading — every eval run
   has both item embeddings and chunk rows (FTS + vector) populated,
   so chunk retrieval works offline.
2. Builds `cmd/recall` once.
3. For each query: the **LLM planner** turns the question into a plan
   (`mode`, `text`, `channel`, `author`, `after`/`before`, `k`); the
   harness renders it as `recall query … --json` (transport: **CLI**),
   runs it with the fake embedder tier pinned, and maps returned
   envelope constituents back to corpus ts values via permalink.
4. Grades:
   - `item_set` — exact set → A; misses+extras ≤ `near_threshold` → B;
     >50 % of expected recalled → C; else F.
   - `content_check` — keyword coverage over returned text/author/
     channel; all `must_contain` + `should_contain` → A, then the
     declared `grade_thresholds` (≥80 % → B, ≥50 % → C, else F).
5. Prints the per-category grade matrix + rollup and writes
   `results/last-run.json` (query, plan, argv, returned ids, grade,
   reasoning).

Planner errors and CLI failures grade F with the error recorded — a
broken backend shows up in the matrix rather than aborting the run.

## Planner backends

Selection (`-planner auto|anthropic|llama`, default `auto`):

- `ANTHROPIC_API_KEY` set → **Anthropic Messages API** via plain
  net/http (model `ANTHROPIC_MODEL`, default `claude-sonnet-4-6`;
  endpoint `ANTHROPIC_BASE_URL` for testing). The SDK is deliberately
  not vendored: the eval suite adds no go.mod entries.
- otherwise → **local llama-server** through `internal/llm`'s
  JSON-schema-constrained `/completion` client (`RECALL_LLM_ENDPOINT`,
  default `http://127.0.0.1:8081`).

Both backends share one system prompt (workspace roster, channel
blurbs, mode semantics, and TODAY pinned to the corpus end date so
"last week"/"this month" resolve against corpus time) and one JSON
plan schema.

## Interpreting the grade

The rollup (`A/B/C/D/F` counts) is the headline. Per query, the JSON
report carries the plan and the exact argv, so a low grade separates
into the two failure classes: a bad *plan* (rerun the argv by hand —
if a better flag combination finds the answer, the planner is at
fault) or a bad *retrieval* (no flag combination surfaces the labeled
items). `reasoning` shows hit/miss/extra counts or the missing terms.

## Extending

1. Add storyline YAML under `corpus/src/` (schema: see any file —
   `channel`, `conversations[].id/start/messages[]`, optional
   `reply_to`/`gap`), run `go run ./test/eval/cmd/gencorpus`.
2. Label new queries in `queries/queries.yaml`; for `item_set` use
   `corpus/index.json` to resolve `channel/conv#i → ts` and record the
   refs in `item_refs`.
3. `go test ./test/eval/...` — the label/corpus consistency tests
   catch stale ids, unreachable terms, and category-coverage gaps.

## Score-probe tool (real-embedder validation)

    go run ./test/eval/cmd/score-probe [-root test/eval] [-state-dir DIR]

Validates chunk-vs-item score distributions against the **real TEI embedder**
(`Qwen3-Embedding-0.6B` at `http://127.0.0.1:8080` by default). Requires a
live TEI sidecar.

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

## Tests

    go vet ./test/eval/...
    go test -race ./test/eval/...

`harness/e2e_test.go` runs the full pipeline (real corpus, real CLI)
with a stub planner and hand-picked plans, and asserts DM decoys ("pork chops"
in the DM) never surface. Per-query expected grades are pinned (deploy-failure
= A, econnrefused = A, ts2345 = B) with chunks enabled. The Anthropic backend
is tested against an httptest stand-in; live-LLM runs are intentionally not
part of `go test`.
