# Name matching

Scope: how a name query is scored against posters' accrued names and
how the matching posters are ranked. The matcher is
[`internal/namematch`](../../internal/namematch/doc.go). How names are
accrued and stored, and the lookup form on each stored name, are in
[ingester-persistence.md §1c](ingester-persistence.md#posters-names-and-the-observation-sequence-007)
and [ingester-posters-jsonl.md §1e](ingester-posters-jsonl.md#name-accrual) and are not repeated here. The
lookup operation and its surfaces are in the
[surface reference](../reference/posters.md#recall-poster-lookup).

The current table values and threshold are in the surface reference's
[Name matching](../reference/posters.md#name-matching) section. This
doc gives the rules those values sit in, not the values themselves.

---

## 1. What is matched

- A query is matched against **every accrued name of every poster**,
  not only the current name. A poster who was renamed is still found
  by any name they have been seen under.
- Poster records are public. Lookup applies no visibility filter.
- There are **no name embeddings** and **no nickname table**. A
  nickname that shares no spelling or sound with the name is not
  found. Either would be adopted only if it clears the adoption bar in the
  [name-matching eval](../../test/eval/README.md#the-name-matching-eval),
  whose embedding arm runs against the live embedding sidecar. The
  embedding arm does not clear it, so names are not embedded
  ([§10](#10-embedding-arm-decision)).
- The matcher is one pure, deterministic leaf over in-memory data. It
  reads no database and holds no state between calls. The core
  lookup, exact-mode poster resolution and the name eval's
  phonetic+fuzzy arm all call it; none of them copies it. It is in
  `audit.DefaultBindingForbidden`, so the CLI and MCP bindings reach it
  only through core.
- The store reads that feed lookup run detached from the request's
  cancellation, because the SQLite driver's per-row interrupt handling
  under a cancellable context would dominate the read. Instead they
  check the caller's context before the read and periodically during
  the scan, and return the context's error when it is cancelled.

## 2. Normalization

- There is one lookup-form function, `namenorm.Lookup` in
  [`internal/namenorm`](../../internal/namenorm/namenorm.go). The
  matcher applies it to the query. Names are matched by the lookup
  form stored on their accrued-name row; the matcher never normalizes
  a name itself. A second normalization would let queries and stored
  names drift apart.
- Lookup forms are accent-free and case-folded, so every rule below
  sees accent-free lowercase text.
- A query that is empty after normalization (whitespace only, a lone
  `@`) is a validation error, never an empty result. A stored name
  whose lookup form is empty never matches.
- Tokens are the space-separated parts of a lookup form. Every length,
  allowance and ratio is counted in **code points**, never bytes.

## 3. The bands

Each name gets the score of the highest match kind it reaches. The
kinds, best first:

| Kind | Matches when | Score within the band |
|------|--------------|-----------------------|
| `exact` | the query equals the whole name | fixed at 1 |
| `prefix` | the name, or one of its tokens, starts with the query | rises with the query's share of the string it starts |
| `substring` | the name contains the query elsewhere | rises with the query's share of the name |
| `typo` | the edit distance to the name or a token is within the allowance | falls with each edit |
| `phonetic` | a Double Metaphone code of the query equals a code of the name or a token | primary-to-primary above any other code pair |
| `ngram` | the padded trigram sets share anything | proportional to their Dice coefficient |

- **The bands never overlap for a one-token query.** Every score of a
  kind lies above every score of each lower kind. This makes the kind
  a true statement of match quality: a reader of a result can trust
  that a `typo` never outranks a `substring` by score. It also lets
  the scorer try kinds from best to worst and stop at the first that
  matches, without computing lower kinds, because no lower kind could
  score higher. A change to the table keeps the bands disjoint.
- **Only a whole-name exact match scores 1.** Prefix tops out below
  exact even when the query is a whole token of the name.
- **Typo** uses the true (unrestricted) Damerau–Levenshtein distance,
  not optimal string alignment: an adjacent transposition is one edit
  and the transposed characters can be edited further. The allowance
  comes from the shorter string's length: none for very short strings,
  one edit for short ones, two for longer ones. Short names would
  otherwise match almost anything at one edit. A distance of 0 is
  never a typo; it is caught by a higher kind.
- **Phonetic** exists for queries whose spelling is far from the name
  but whose sound is not: `mycc` is three edits from `Mike`, past any
  typo allowance, and shares too few trigrams with it for an n-gram
  score to reach the threshold, yet both code `MK`. Without the
  phonetic band the intended poster would not be found.
- **N-gram** is the Dice coefficient of the two character-trigram
  sets, each string padded with two leading spaces and one trailing
  space, so the start of a name weighs more than its end. It is the
  catch-all band, compared over whole lookup forms.

### Double Metaphone

- Codes are the primary and alternate codes of the published
  algorithm, cut to the standard four characters. Only the letters
  A–Z are coded. A name in another script has empty codes and never
  matches phonetically; the other kinds still apply.
- Because lookup forms are accent-free, an accented letter is coded
  as its base letter (`Ç` is coded as `C`). This is a recorded decision:
  one normalization for every kind outranks the few accented letters
  the algorithm codes specially.
- The implementation follows the published algorithm, including its
  end-of-word padding, so a final `-ach` codes `K`. Where library
  ports differ, the published algorithm wins. Reference vectors next
  to the matcher pin the codes.

### Per-call computation

Phonetic codes and trigrams are computed per call: once for the query,
and once for each distinct lookup form only when its score reaches that
kind. Nothing is
stored, so no migration carries them, and a table or algorithm change
takes effect on the next call.

- A name's score depends only on its stored lookup form and the query,
  so each call scores every **distinct lookup form once** and applies
  that score to every name holding it. Accrued names share forms
  heavily (shared and repeated names, renames back).
- The distinct forms may be scored on several goroutines. Each score
  lands in its form's own slot, and the posters are merged in input
  order on the calling goroutine, so the result never depends on
  scheduling. A panic while scoring is handed back to the calling
  goroutine, so it fails only that call, not the process.
- **Nothing is kept between calls.** Every result reflects the names
  as they are read for that call, and there is no cache to invalidate.

## 4. Multi-token queries

- A query with more than one token is scored two ways: as a whole, and
  token by token. Each query token takes its own best score against
  the name by the table above.
- The **combined score** exists only when every token scores above
  zero. It is the exact mean of the token scores, capped below 1.
- The combined score's kind is the **lowest** token kind, so the kind
  never claims more than the weakest token earned, and it is **never
  higher than `prefix`**. Only the whole query equalling the whole
  name is `exact`; a combined score is always below 1, so labelling
  it `exact` would contradict §3. A token that equals a one-token name
  is a whole-token prefix of it, so a repeated query such as
  `mike mike` against `Mike` is a `prefix` match at the cap.
- The combined score replaces the whole-query score only when strictly
  higher; on a tie the whole query's kind stands. A whole-query exact
  match is final.
- The cap keeps the rule in §3: only a whole-name exact match scores
  1, so a reordered or partly typed full name never ties the real
  thing.
- Bands may overlap for multi-token scores; a mean of mixed kinds sits
  between them. The kind still reports the weakest token.
- The mean, the cap and the strict-higher test are all decided on
  exact values (§7), so a mean that lands exactly on the cap, on the
  whole-query score or on the threshold is treated as equal to it,
  however many tokens it averages.

## 5. Poster score, threshold and order

- A poster's score is the score of its **best-matching name**. Among
  names with equal scores, the matched name is chosen by: the current
  name first, then the more recently observed (higher last-seen
  observation sequence), then the bytewise-smaller display form, then
  the bytewise-smaller lookup form. This is a total order, so the
  reported name never depends on input order.
- Inputs that share a poster ID are one poster holding all their
  names.
- A poster is returned only when its score is at least the
  **threshold**.
- Results are ordered by **score descending, then poster ID
  ascending, bytewise**. The list is complete and unpaged at this
  layer. Ambiguity is returned as a ranked list; the matcher never
  picks one poster for the caller. Two posters tied on score are both
  returned, in poster-ID order.
- Each candidate reports its matched name, whether that name is
  current, and the poster's current name (empty when the poster has
  none), so a caller can show who a former name belongs to now.

## 6. Exact mode

Exact mode matches only names whose stored lookup form equals the
normalized query. Every candidate scores as `exact`. It runs through
the same ranking path, name tie-breaks and order as fuzzy matching, so
several posters sharing a name come back as a ranked list here too.

## 7. Determinism

- Identical inputs give identical results in any input order, on every
  run, and for every caller, since all of them go through the one
  ranking path.
- **Scores are exact fractions while they are computed and
  compared.** The table is held in whole hundredths, so every band
  score is an exact fraction of integers, and a multi-token combined
  score is the exact mean of its token fractions. Every comparison
  that decides a match is made on these fractions: between kinds,
  against the multi-token cap and the whole-query score, between a
  poster's names, and against the threshold. A score that equals a
  band edge, the cap or the threshold is therefore equal to it, and
  none of these comparisons can flip with floating-point rounding,
  however many terms a mean sums.
- **A score becomes floating point when reported**, by one correctly
  rounded conversion. The reported value is the floating-point number
  nearest the exact score, so a band edge reports as the table's
  decimal.
- **The result order compares the reported score.** Posters are
  ordered by the reported floating-point score descending, then poster
  ID ascending, bytewise. This is the one floating-point comparison.
  The order must be the one callers see and the one keyset paging
  resumes by (score, poster ID), so a page boundary never skips or
  repeats a poster on unchanged data. A correctly rounded conversion is
  monotone, so this order equals the exact order except that two
  different exact scores that report as the same number are tied and
  ordered by poster ID.

## 8. Tuning rule

The scoring table and the threshold change only together with a
recorded name-eval run: the
[name-matching eval](../../test/eval/README.md#the-name-matching-eval)'s
phonetic+fuzzy arm, which runs offline, is run before and after the
change, and both runs' metrics are recorded with the change. The
table-driven matrix next to the matcher changes in the same change.
A value changed without both is a regression, whatever it fixes.
The eval's labeled set, command and metrics are described there. The
embedding arm's run leaves the table and threshold unchanged
([§10](#10-embedding-arm-decision)).

## 9. Dependencies

- **Double Metaphone is implemented in-repo**, from the published
  algorithm description. The typo distance and trigram Dice are in-repo
  on the standard library. The matcher adds no module.
- **Normalization comes from `golang.org/x/text`**, which `go.mod`
  already carries. The matcher uses it only through
  `internal/namenorm`. The matcher's production imports are the
  standard library and `internal/namenorm`.
- Both are pure Go and license-compatible. No cgo and no service is
  involved, so the matcher runs anywhere the binary runs.
- Should a `go.sum` line ever match the host-neutrality check by
  chance, the fix is another module version, never an exclusion from
  the check.

## 10. Embedding-arm decision

Embeddings are **not adopted** for name matching. The embedding arm of
the [name-matching eval](../../test/eval/README.md#the-name-matching-eval)
was evaluated in the default variant against the live embedding sidecar
and did not meet the adoption bar. The recorded comparison below came
from a clean tree (`run.dirty` was `false`). Its raw output is not a test
fixture and is not retained in the repository. These historical results
do not establish validation of the current revision.

### The set

The committed labeled set in [`test/eval/names/`](../../test/eval/names/),
with its provenance record
[`provenance.yaml`](../../test/eval/names/provenance.yaml). There is no
shortfall.

| category | queries | target | shortfall |
|----------|--------:|-------:|----------:|
| sound-alike | 31 | 15 | 0 |
| transposition | 30 | 15 | 0 |
| nickname | 32 | 15 | 0 |
| partial-name | 30 | 15 | 0 |
| overall | 123 | 100 | 0 |

### The embedder and the threshold

- **Embedder:** model `Qwen/Qwen3-Embedding-0.6B`, dimension 1024 (from
  the results). The sidecar's `/info` reports `model_dtype` `float32`,
  TEI `version` `1.9.4` and `model_sha` `null`; the results do not hold
  these three, so they are recorded here by hand.
- **Threshold:** `0.8308549784854009`, match `exact`. It is fixed
  without labels, before any metric, from the 12546 distinct observed
  query–poster similarities: the highest one whose neighbour total over
  the 123 queries, counted before de-duplication, is at least the
  phonetic+fuzzy candidate total. Target total 196 (mean
  1.5934959349593496 per query); achieved total 196 (the same mean).
  Texts are embedded raw, with no instruction prefix on either side.

### Metrics

Rates are rounded to four decimal places, halves up; the integer
totals behind them are exact. Each rate cell is the rate, then its
integer total over the category's queries.

| category | PF top-5 | EMB top-5 | PF wrong-person | EMB wrong-person | PF candidates | EMB candidates |
|----------|---------|-----------|-----------------|------------------|---------------|----------------|
| sound-alike | 0.9677 (30/31) | 0.9677 (30/31) | 0.6774 (21/31) | 4.6452 (144/31) | 51 | 174 |
| transposition | 1 (30/30) | 1 (30/30) | 0.6667 (20/30) | 2.2333 (67/30) | 50 | 97 |
| nickname | 0.1875 (6/32) | 0.1875 (6/32) | 0.9063 (29/32) | 1.2813 (41/32) | 35 | 47 |
| partial-name | 1 (30/30) | 1 (30/30) | 1 (30/30) | 1 (30/30) | 60 | 60 |
| **overall** | **0.7805 (96/123)** | **0.7805 (96/123)** | **0.8130 (100/123)** | **2.2927 (282/123)** | 196 | 378 |

PF is the phonetic+fuzzy arm; EMB is the embedding arm. A wrong-person
total is the count of wrong-poster candidates.

### The bar and the verdict

- **Bar:** the embedding arm must raise the
  overall top-5 hit rate by at least 5 points and must not raise the
  overall wrong-person rate.
- **Verdict:** `top5_delta_points` 0, `wrong_person_rate_delta`
  1.4796747967479675, `top5_met` false, `wrong_person_met` false:
  **not met**.
- **Reason:** the appended neighbours introduce wrong persons — all of
  them here — which the strict bar rejects. The per-query lists in the
  evidence show 182 appended neighbours, none the correct poster, on 18
  of the 123 queries. This does not mean embeddings never help name
  matching; it means this variant, at a threshold matched to
  phonetic+fuzzy's candidate volume, adds no correct poster to this set
  and many wrong ones.

### Consequence

Nothing is built. Names have no rows or schema in the embeddings
table, no poster operation calls the embedder, and the matcher has no
nickname table (§1). No follow-up is filed, since the bar is not met.
The scoring table and threshold are unchanged (§8).
