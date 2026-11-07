# The name-matching eval

Measures poster name lookup: how well the name matcher
([docs/architecture/name-matching.md](../../docs/architecture/name-matching.md))
finds the one poster a misspelled, nicknamed or partial name refers to, over
a committed labeled set. The phonetic+fuzzy arm runs offline; the opt-in
embedding arm needs the live embedding sidecar. The retrieval eval beside it
is in [README.md](README.md).

The set lives in `test/eval/names/`:

| file | contents |
|------|----------|
| `posters.yaml` | posters, each with a placeholder ID and its names; every name part records its source |
| `queries.yaml` | labeled queries, each with a category, exactly one label (the correct poster's ID) and a source |
| `provenance.yaml` | the provenance record: sources, licences, retrieval dates, selection rules, category definitions, the overlap rule, rejected sources, and the recorded per-category counts and shortfall |
| `names.go` | the loader (package `names`), which embeds the three files and validates them |

## Categories and targets

Every query is in one of four categories, in this fixed order:

- **sound-alike**: a different registered given-name spelling with an
  identical recorded pronunciation ("Jonn" for "John"). An abbreviation the
  pronouncing dictionary reads as the full name counts ("Wm" for "William").
- **transposition**: a registered given-name spelling equal to the poster's
  given name with one pair of adjacent letters swapped.
- **nickname**: a listed nickname for the given name that is not a leading
  part of it ("Bob" for "Robert", "Liz" for "Elizabeth").
- **partial-name**: a listed nickname that is a leading part (proper prefix)
  of the given name.

The project examples ("mycc" for "Mike" as a sound-alike, "Bob" and "Liz" as
nicknames) are in their categories by explicit designation. The record holds
the exact definitions and the overlap rule that places a query fitting two
categories. The targets are at least 100 queries overall and at least 15 per
category; the actual counts and any shortfall are in the `counts` section of
[`names/provenance.yaml`](names/provenance.yaml). A shortfall is recorded,
never filled.

## Real-world data only

Every entry comes from a permissively licensed public source recorded in the
provenance record (URL, licence, licence URL, retrieval date, selection
method, attribution): US given names from the CC0 `babynames` package of US
Social Security Administration data, 2010 US Census surnames (public domain),
the carltonnorthern/nicknames list (Apache-2.0) and the CMU Pronouncing
Dictionary (BSD-2-Clause). The licence policy accepts public domain, CC0, MIT,
BSD, Apache-2.0, CC BY and OGL v3 with attribution recorded, and excludes
share-alike, non-commercial and research-only terms; refused sources are
listed in the record with the reason.

Nothing is synthesized to fill a gap, and no entry is generated or chosen by
the matcher's edit, phonetic or n-gram operations: every entry the recorded
selection rules yield is kept. The last selection rule is a deterministic cap: per category, targets are visited in common-name rank
order, each target with an eligible candidate contributes one query (the
candidate with the most SSA births), and a category stops after 30 targets.
The project examples sit outside the cap; the record's `cap` rule records,
per category, the uncapped eligible entries and the targets that have one.

The only entries not from a public source are the three project examples and
the given names of the "Mike" and "Mick" posters, which carry the
`project-examples` source (kind `project-example`, licence
`project-internal`). A query with that source is marked as a project example.

## Labeling rules

- Each query has exactly one correct poster, and no query equals (after the
  matcher's normalization) a name or name token of any other poster.
- Distractor posters, which no query labels, are present: for example
  "Mick", a sound-alike of "Mike".
- Names are ordinary given names and surnames; poster IDs are placeholders
  on the instance `work`.

## What the loader checks

Loading reports every violation at once, each naming the file and entry. It
rejects a query with zero or several labels or a label naming no poster; an
ambiguous label; a query or name part with no source, a source absent from
the record, or a source whose `feeds` list does not cover the entry's
category (or poster names); a provenance source missing a title, URL,
licence, licence URL, retrieval date, `feeds` or selection method, or with a
licence outside the policy; an unknown category; recorded targets,
counts or shortfall that disagree with the data; and a structurally invalid
set (unknown field, missing or duplicate ID, empty text, malformed poster ID,
duplicate query text). A shortfall is reported, never rejected.

## Extending the set

1. Add a real entry: a poster to `names/posters.yaml` or a query to
   `names/queries.yaml`, taken from a recorded source by the recorded
   selection rules, with its source ID set. A new source gets a full entry in
   the record's `sources` list within the licence policy; a changed rule is
   updated in `selection_rules`.
2. Update the `counts` section of the record to match the data.
3. `go test ./test/eval/names/`: the loader and committed-set integrity tests
   catch a malformed addition.

## Running the eval

From the repository root:

    go run ./test/eval/cmd/name-eval

This runs the phonetic+fuzzy arm over the committed set and prints the
results JSON to stdout. It needs no sidecar or state directory and dials
nothing. It reads the recall commit and working-tree state with git, so it
must run inside the repository.

| flag | effect |
|------|--------|
| `-embedding` | also runs the embedding arm, then the adoption-bar verdict |
| `-tei-endpoint URL` | the embedder for `-embedding`; without `-embedding` it is an error. If unset, `RECALL_TEI_ENDPOINT` is used, else `http://127.0.0.1:8080`. The endpoint must be loopback |
| `-out PATH` | also writes the results to `PATH`, which must not exist |
| `-per-query` | adds each query's candidate lists to the results |

Positional arguments are rejected. Any error prints `name-eval: <message>` on
stderr and exits 1.

No `go test` tier (`go test ./...`, `make release-validate`,
`make eval-live`) runs an eval with this command. With `-embedding` it first
probes the embedder and records the model it reports; if the probe fails it
stops before either arm runs. The embedder is used as a client only: names
and queries are embedded in memory in sequential batches, and no recall
state, store or embeddings table is opened.

**Output.** The results JSON always goes to stdout; with `-out` the same
bytes also go to the file, written last. The path is checked before any arm
runs: an existing file or a missing directory is refused. The command never
overwrites a file, leaves no file when anything fails, and never creates a
temp directory.

## The arms

- **Phonetic+fuzzy**: the shipping matcher's in-memory ranking entry point
  (`namematch.Rank`, the one core lookup uses) in fuzzy mode, over the set's
  posters. Every name is current and equally recent. Each query keeps the
  matcher's complete, unpaged list in its order.
- **Embedding, default variant**: the phonetic+fuzzy list first, unchanged,
  then the embedding-only neighbours appended: posters not already in it
  whose similarity is at or above the threshold, by similarity descending,
  poster ID breaking ties. A poster's similarity is the cosine of the query's
  vector with its best-matching name's vector. Texts are embedded raw, with
  no instruction or prompt prefix (every poster name in its full display
  form, every query as written), as recall's own embedder client sends them.

**The threshold is fixed without labels.** Its only inputs are the
query–poster similarities and the length of each query's phonetic+fuzzy
list. The candidates are the distinct observed similarity values. At a
threshold, a query's neighbours are all posters at or above it, counted
before de-duplication. The threshold chosen is the one whose neighbour total
over all queries equals the phonetic+fuzzy candidate total; when none matches
exactly, the highest one whose total is at least that. The comparison is on
integer totals. The results record the threshold, whether it matched
`exact` or `highest-at-least`, the method in words, and the target and
achieved totals and per-query means. If no observed value qualifies, the arm
fails and no results are written.

## Metrics

Each arm reports one row per category, in the fixed order, and an overall row
computed from the totals, not as a mean of the category rates.

- **top-5 hit rate**: the share of queries whose labeled poster is among the
  first 5 candidates.
- **wrong-person rate**: the mean, over queries, of the number of candidates
  that are not the labeled poster, wherever they rank.
- **mean candidates per query**: the arm's candidate count divided by the
  queries.

Each row also carries the integer totals behind the rates (`queries`,
`top5_hits`, `wrong_person_candidates`, `candidates`). A category with no
queries reports `queries: 0` and `null` for every rate.

Runs are deterministic: the same set and code (and, for the embedding arm,
the same vectors) give identical results except the `run` object. To compare
two runs, drop it, for example with `jq 'del(.run)'`.

**Adoption bar.** When both arms run, the verdict applies the bar to the
overall rows. It is met only if the embedding arm raises the overall top-5 hit
rate by at least 5 percentage points over phonetic+fuzzy and does not raise
the overall wrong-person rate, decided on integer totals: 100 × (hits gained)
≥ 5 × (queries), and a wrong-person total not higher. The reported deltas are
for reading only.

## The results JSON

Top-level fields, in order:

| field | contents |
|-------|----------|
| `schema` | the results schema version |
| `run` | `commit`, `dirty` (tracked files modified) and `started_at`; the only part that differs between identical runs |
| `set` | `content_hash` of the three set files, and `counts`: the loader's per-category and overall counts, targets and shortfall |
| `phonetic_fuzzy` | `categories` and `overall` metric rows |
| `embedding` | `null` unless `-embedding`; otherwise `variant`, `embedder` (`model_id`, `dim`), the `threshold` record, and `categories` and `overall` metric rows |
| `verdict` | `null` unless both arms ran; otherwise the bar `rule`, `top5_delta_points`, `wrong_person_rate_delta`, `top5_met`, `wrong_person_met` and `met` |
| `per_query` | only with `-per-query`: per query its `id`, `category`, `text`, `label`, the `phonetic_fuzzy` list, and `embedding_appended` (`null` when that arm did not run) |

Each candidate is `poster_id`, `name` (the name it was found by), `score` and
`kind` (the matcher's match kind, or `embedding` for an appended neighbour).

**Retention.** Commit only reports that tests read as fixtures. Other runs,
adoption comparisons included, stay outside version control; output in
`results/` is ignored by default. Follow the
[engineering-best-practices.md, Eval-output retention rule](../../docs/architecture/engineering-best-practices.md#eval-output-retention-rule).
The recorded embedding comparison and the adoption decision are summarized in
[name-matching.md §10](../../docs/architecture/name-matching.md#10-embedding-arm-decision).

## Tests

`go test ./test/eval/names/ ./test/eval/cmd/name-eval/` runs the loader,
committed-set integrity, metric, embedding-arm, offline-arm and command
wiring tests; none dials a real embedder. `go test -v -run TestIntegrity
./test/eval/names/` logs the counts and shortfall without asserting a target
is met. The names the tests compare against are
in `testkit/name_eval_constants.go`, registered in the no-corpus-literals
deny-set.
