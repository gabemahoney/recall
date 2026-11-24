# Sidecars: embedder and chunker

What the two sidecars do for serve, how one-shot commands reach them, and what
the chunk and summary workers log. Setting them up is in the setup guide's
[embedder](setup.md#4-embedding-sidecar-embedder) and
[chunker](setup.md#5-chunking-sidecar-chunker) sections; their supervisor
keys are in the [supervisor config file](supervisor-config.md#keys).

The serve behavior below assumes
[semantic search is on](setup.md#2-model_configyaml). Its off startup and
worker selection are in
[Semantic search switch](../architecture/semantic-search.md#semantic-search-switch).

With the supervisor's startup switch off, it runs serve only. Sidecar
sections may be omitted under the [config rules](supervisor-config.md#keys),
and [status records both sidecars off](../reference/surfaces.md#supervisor-block).
To enable them, change the switch and stop and start the supervisor;
[restarting an off sidecar is refused](supervisor-operations.md#start-stop-and-restart).

## The embedder

The embedder's health endpoint is `GET /info`. The supervisor uses it for
readiness, and serve's availability probe uses it to report the embedder up
or down. The embedder is stateless with respect to the recall corpus.
Restarting it while enabled (`recall supervise restart embedder`) loses no data.

The supervisor points supervised serve at the embedder on `embedder.port`
(see [Child environments](supervisor-config.md#child-environments)); to move
it, change `embedder.port` and restart the supervisor.
`RECALL_TEI_ENDPOINT` applies only to a [foreground `recall serve`](serve.md)
and one-shot commands such as `recall query`, `recall topic search` and
`recall status`, when the embedder is not on the default port:

```
export RECALL_TEI_ENDPOINT=http://127.0.0.1:<embedder.port>
```

The endpoint must be a loopback URL (`127.0.0.1`, `::1`, or `localhost`).
Non-loopback endpoints are refused at construction.

## Embedder tier selection

`recall` supports two embedder tiers, selected by `RECALL_EMBEDDER`:

| `RECALL_EMBEDDER` value | Tier | Description |
|-------------------------|------|-------------|
| unset or `tei` | Real TEI (default) | Connects to the loopback TEI sidecar. Production path. |
| `fake` | Deterministic fake | In-process concept-basis fake embedder. Offline / test use only. |
| Any other value | Unknown | Resolution fails with `RECALL_EMBEDDER="<value>": unknown tier (want "tei" or "fake")`. Command behavior is described below. |

When `RECALL_EMBEDDER` is unset or empty, the real TEI tier is used.

`recall topic search` resolves an embedder lazily, only for semantic and
hybrid after argument and cursor validation. A resolution failure produces
the fixed Topic refusal `embedding backend unavailable`, without resolver
details. Lexical search and every other Topic command never consult embedder
settings. `recall query` resolves eagerly and exits on a resolution error; a
one-shot `recall status` reports the embedder down. `recall serve` follows
the [explicit model-config startup rule](setup.md#four-startup-refusal-cases).

**Fake tier (`RECALL_EMBEDDER=fake`).** Requires `RECALL_FAKE_CONCEPT_TABLE`
to be set to the path of a concept-table JSON file. The JSON shape is
`{"concept-a": ["kw1", "kw2"], ...}`: a map from concept name to a list of
keywords that the fake uses as a deterministic basis for embedding.

```
export RECALL_EMBEDDER=fake
export RECALL_FAKE_CONCEPT_TABLE=/path/to/concepts.json
```

If `RECALL_EMBEDDER=fake` but `RECALL_FAKE_CONCEPT_TABLE` is unset or the file
is missing or malformed, the behavior differs by command:

- **`recall query`:** exits non-zero on this construction error. If
  `RECALL_FAKE_CONCEPT_TABLE` is unset, the error contains both env vars:

  ```
  RECALL_EMBEDDER=fake requires RECALL_FAKE_CONCEPT_TABLE to point at a JSON concept-table file
  ```

  If the path is set but the file is missing or malformed, the error is the
  underlying I/O or JSON parse error.
- **`recall serve`:** a valid explicit model config permits the degraded
  startup routes; without it, the original resolver error takes priority.
- **`recall topic search`:** semantic and hybrid give the fixed Topic
  unavailable refusal; lexical and other Topic commands are unaffected.
- **One-shot `recall status`:** the embedder health seam is disabled and
  status reports the embedder down, the same as an unreachable TEI sidecar.

The fake tier is the main input to the eval suite (`test/eval`), which uses it
to run offline without a GPU. It is not intended for production deployments.

## The chunker

The chunker is a background pipeline worker that produces chunk rows (FTS and
vector) from ingested items. The query path reads those rows for direct chunk
retrieval on both surfaces; the sidecar itself is never called during
retrieval, only at ingest time.

If the sidecar is unavailable, the query path stays operational (chunk rows
already in the store continue to be searched); the ingest path reports
`not_operational` with reason `chunking backend unavailable` because new items
cannot be chunked until the sidecar recovers.

**Backfill guarantee.** Chunk rows are guaranteed present for all eligible
historical data because the chunk worker processes all `pending_chunk` rows
regardless of when items were originally ingested. Any item ingested before
the chunker started (or while it lagged) accumulates a `pending_chunk` row
that is processed on the next drain cycle, with no separate backfill path or
operator action. The exception is a piece of two or three messages whose
chunk text the embedder refuses even on its own: it is left without a chunk,
and its messages stay searchable on their own (see
[Chunk and summary worker log lines](#chunk-and-summary-worker-log-lines)).

Like the embedder, the chunker is stateless. Restarting it while enabled
(`recall supervise restart chunker`) loses no data.

The supervisor points supervised serve at the chunker on `chunker.port`; to
move it, change `chunker.port` and restart the supervisor.
`RECALL_LLM_ENDPOINT` applies only to a [foreground `recall serve`](serve.md)
and one-shot commands such as `recall status`, when the chunker is not on the
default port:

```
export RECALL_LLM_ENDPOINT=http://127.0.0.1:<chunker.port>
```

## Chunk and summary worker log lines

The chunk and summary workers inside `recall serve` write a line to serve's
stderr (`serve.log` under the supervisor, see
[Logs](supervisor-operations.md#logs)) when a queue row needs a workaround, is
retried or fails. `recall status` does not show these rows; this log is where
they appear. A chunk worker line names the row and its conversation, a
summary worker line the row and its chunk:

```
recall chunk worker: row <id> (source "<source>", scope "<scope>"): <event>
recall summary worker: row <id> (chunk <chunk id>): <event>
```

A row whose stored payload cannot be read is `failed`; its line names only
the row: `row <id>: malformed payload, marked failed`.

A chunk row that completed after a workaround gets one line, with one or
both of these events, separated by `; `:

| `<event>` | Meaning |
|-----------|---------|
| `tier-2 resolver rejected a request for <n> boundaries: <error>; bisected into <m> more requests, <k> boundaries left as splits` | The chunker refused or garbled one of the row's boundary requests (`<error>` says how), so recall split it into smaller requests. A request holds at most 4 boundaries and at most 1,800 bytes of their messages as shown to the chunker (fewer boundaries when the messages are long), but always at least one: `<n>` is the size of the first one refused, and `<m>` counts the smaller requests for the whole row. The `<k>` boundaries the chunker refused even one at a time stay as splits, which only makes chunks smaller. When the chunker refused every request of the row but answered recall's check, the event ends with `(it rejected every request for this row, but still answers others)`. |
| `embedder rejected the chunk text of a span of <n> items: <error>; split it and wrote the pieces it accepted` | The embedder refused one chunk's text, so recall wrote it as smaller chunks where it could. Refused pieces of two or three messages, too small to split, add `; gave up on <k> pieces it still rejected, left unchunked and skipped by later rows until one of their items is edited or deleted, or recall restarts: items <first>-<last>, …` (item IDs; five pieces at most, then `and <j> more`). Those messages get no chunk but stay searchable on their own. |

Here, “edited” includes a stored metadata update to thread grouping, such as
a late reply giving its root a thread key. After a text or grouping change,
deletion, or `recall serve` restart, the piece's remaining messages are
retried when later queued work for that conversation runs. Restart clears the
memory; it does not recreate completed jobs.

Retries and failures:

| `<event>` | Meaning |
|-----------|---------|
| `will retry: the chunker appears to refuse every request, not only this row's (check its context size per slot, version and model); its latest rejection: <error>` | The chunker refused this row's request and is not known to answer any other: it refused recall's latest check, has answered nothing since serve started, or (summary rows) the chunk recall checks with has since changed or been deleted. The fault is then the sidecar, not the row, so nothing is split, given up or counted against the row. The embedder's line reads `the embedder appears to refuse every request, not only this row's (check its maximum input length, version and model)`. |
| `will retry: could not check whether the <chunker or embedder> still answers other requests, its probe failed: <error>; its latest rejection: <error>` | The sidecar refused this row's request, then could not be reached for the check. Retried like an outage. |
| `will retry: <error>`, any other `<error>` | The sidecar is down, busy or timed out, or its endpoint or credentials are wrong. A chunk row's next attempt reuses the boundary verdicts the chunker already gave it. |
| `rejected (<n> of 3 before failing), will retry: <error>` | Summary rows only. The chunker refused or garbled this row's own summary request while it answers others. |
| `rejected 3 times, marked failed; the chunk keeps no topic summary: <error>` | Summary rows only. The row is `failed` and is never retried, not even after a restart. The chunk is still searchable. |

Retry lines are written at most once a minute per worker. The next line of
any kind after left-out retries ends with `(plus <n> retries not logged)`. A
chunk worker retry line lists its attempt's workarounds in `[…]` after
`<error>` and before that count; there the embedder event ends with
`; <k> pieces too small to split were still rejected` instead of
`gave up on …`, since the row did not complete.

What to do:

- **Occasional `tier-2 resolver rejected` or `embedder rejected` lines:**
  nothing; chunking goes on. If `tier-2 resolver rejected` lines are
  frequent, `<error>` and `chunker.log` show why; with
  `exceeds the available context size`, a larger `--ctx-size` saves the
  extra requests. For an `embedder rejected` line, `embedder.log` shows the
  refused request.
- **`appears to refuse every request` lines that keep coming:** for the
  chunker, its context per slot (`--ctx-size` divided by `--parallel`) is too
  small for any request, or the llama-server binary or model is not the
  provisioned one. Raise `--ctx-size` in `chunker.args` (a larger context
  takes more RAM) or restore the binary and model, run
  `recall supervise stop` and the start command, and repeat the
  [chunker start checks](setup.md#5-chunking-sidecar-chunker); check 3 then
  reports the new `n_ctx`. For the embedder, `embedder.log` shows the refused
  requests. The rows wait meanwhile and resume within a minute of the fix.
  Until a sidecar has answered a request since serve started, recall cannot
  tell a row's own refusal from this, so one such line just after a start,
  followed by normal progress, needs no action.
- **Other `will retry` lines that keep coming, `could not check`
  included:** fix the sidecar named in `<error>`: its row in the
  [supervisor block](health-checks.md#reading-the-supervisor-block), its log
  and its port. The rows drain once it answers.
- **Summary `rejected` lines:** `<error>` and `chunker.log` show the refusal.
  With `exceeds the available context size`, raise `--ctx-size` as above;
  rows already `failed` stay without a topic summary.
