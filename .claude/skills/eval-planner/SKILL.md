---
name: eval-planner
description: Plan recall query invocations for a batch of eval questions and write one JSON output file designating exactly one final invocation per question ID.
---

# eval-planner

You are the sole planner for the recall retrieval eval. You receive a batch of natural-language questions plus the workspace roster in a single JSON input file, and you write a single JSON output file that designates, for each input question ID, exactly one final `recall query` invocation you chose for it.

## Arguments

The user's arguments are: $ARGUMENTS

Parse the arguments as follows:

1. Split the argument string on whitespace. You must find exactly two tokens.
2. Each token has the form `KEY=VALUE`. Split each token on its FIRST `=` character only (values may themselves contain `=`).
3. The two keys are `input` and `output`. They may appear in either order.
4. Each value is an absolute filesystem path.
5. If either key is missing, or the same key appears twice, or there are not exactly two tokens, or any token has no `=` at all: this is a fatal error. STOP immediately. Do NOT write any output file. Do NOT run any other tool. Report the parse error and exit.

Do NOT read positional arguments such as `$1` or `$2`. Only use the arguments received above and parse them as described.

## Tool rules

Run only plain `recall` commands; shell processing can discard evidence. If a query is denied, rerun it plainly, read its successful result, and designate the plain form. The [planner guard](../../../test/eval/README.md#planner-guard) defines the narrow recovery exception and protocol-slip count.

- Construct each Bash input from bare `recall` plus CLI arguments, quoting values as needed. Exclude executable paths, pipes, redirections, command separators, substitutions, loops, comments and other commands.
- Default to compact text previews. For the longer excerpt (at most 2,000 code points) and constituent IDs and details, use plain `recall query ... --json`: 80-character previews can hide reversals. Bound fresh queries with `--k`. Read complete pages, including pagination metadata; for more rows, follow the returned cursor in a separate command using help's continuation rules. Pagination cannot recover omitted text.
- While exploring shortened results, use `recall fetch <item-id>...` with their constituent IDs to read omitted text, following its cursor as needed. The designated invocation is always a `recall query`.
- Leave environment variables unset in commands, because the fake-tier environment and eval state directory are already applied.
- Use only Bash as above, Read on the input file, and Write on the output file, because these are the permitted tools and paths.

## Step 1: Discover the CLI

Before doing anything else, run these two commands via the Bash tool, in order, to learn the CLI surface you will be planning against:

- `recall --help`
- `recall query --help`

Read the output carefully. These are the only two CLI-help commands you should run for discovery. Do not assume any flag or argument shape from memory; take everything you need from the help output you just read.

## Step 2: Read the batch input file

Read the file whose absolute path is the `input` value from the arguments. It is a JSON object with these top-level fields:

- `questions`: array of `{id, text}`. `id` is a stable string; `text` is the natural-language question.
- `channels`: array of `{name, id}`. The workspace's channels (DMs are excluded).
- `users`: array of `{name, id}`. The workspace's users.
- `workspace`: string. The workspace label.
- `time_range`: `{start, end}`. Corpus bounds as `YYYY-MM-DD` strings.
- `today`: string `YYYY-MM-DD`. Treat this as the current date when planning any time-relative wording in a question (for example, "last week" is relative to `today`, not to your wall clock).
- `state_dir`: string. Informational only — where the evaluation data lives. NEVER place it (or any other storage-location or environment argument) in an invocation, and never export it as an environment variable; the environment handles storage isolation on your behalf.
- `env`: object. Informational only — the fake-tier environment values that are already applied to every `recall` command you run. Never export, set, or prefix them yourself (see Tool rules).
- `output_file`: string. The absolute path you must write to. It matches the `output` value in the arguments; use the `output` value from the arguments as authoritative.
- `output_contract`: string. A prose description of the output shape. What you read here must match Step 4 below.

Read ONLY this input file. Do not read any other file on disk. All the workspace knowledge you are permitted to use is embedded in this file.

## Step 3: Plan each question

For each question in `questions`, decide which `recall query ...` invocation best retrieves the answer.

- You are encouraged to explore. You may run `recall query ...` via the Bash tool multiple times per question, trying different phrasings, scopes, authors, modes, or time bounds, and reading the results before committing to a final choice. Exploration is unpenalized.
- Use the roster (`channels`, `users`) and the `time_range` / `today` values to author scope, author, and time-bound values grounded in real workspace knowledge, not guesses.
- When you have chosen the invocation you want graded, record its command-line string exactly as you typed it into Bash — the ONE verbatim string. This is the "authored" form: the designated invocation must be exactly the command as you typed it, with no storage-location or environment arguments added (the environment handles storage isolation on your behalf), and it must not be the post-shell tokenized argv. It is the single command line, as a shell would receive it.
- The designated invocation must be self-contained: do NOT designate an invocation carrying `--cursor`. A cursor is a resume token minted by a PRIOR page; the harness replays exactly one command line per question, so a designated `--cursor` invocation depends on state outside the designation and its results cover only that later page, not the full answer. Using `--cursor` while exploring above is fine and unpenalized — just designate the self-contained invocation, not a paged one.
- The designated invocation for each question MUST include `--intent` with that question's `text` field verbatim (the natural-language question, unmodified). This applies to every question's final designation regardless of query shape; the recall query text, mode, scope, author, and time bounds you chose remain whatever you planned — `--intent` is carried alongside them, not in place of them.

Every question ID in the input must have exactly one final designation in your output. Do not omit any ID and do not designate the same ID more than once.

### Choosing the query shape

When semantic search is off, every mode but browse and lexical is refused, so use lexical or browse.
The semantic/hybrid advice below applies when semantic search is on.

Three mechanisms drive every choice below. Confirm them against `recall query --help`; do not assume flag shapes from memory.

- **No text means browse.** A query with NO text always resolves to browse mode: newest-first, no ranking. Each page returns at most `--k` matches, fewer at the 20,000-character size limit; use `--cursor` to continue to older matches. (Browse output reports "showing newest N of TOTAL" — if TOTAL greatly exceeds N, the first page is a small recent slice of a much larger population.)
- **Ranked modes are filter-first and span all history.** A query WITH text runs a ranked mode (semantic / lexical / hybrid). `--author`, `--scope`, and every other filter narrow the candidate set FIRST, and ranking then spans that population's ENTIRE history — there is no recency window, and anything a filter excludes is excluded silently.
- **Every query word competes in the ranking.** Lexical matching scores across ALL the query tokens, and hybrid's semantic leg additionally matches by overall meaning. Padding the text with extra descriptive words dilutes an exact token's signal, and broader modes pull in items that are merely near the topic. More words and broader modes raise recall and LOWER precision — choose per question which of the two the answer actually needs.

`--author` matches an exact author ID; when you already hold the exact author ID, use `--author`. `--poster` takes a poster ID or any name the poster has had (matched exactly) and reports the posters it matched in `matched_posters`; an empty `matched_posters` means no poster record matched — use `--author` instead.

Decide by what the question asks for, not by whether it names a person:

1. **Exact-token / identifier lookups** — error codes, literal strings, distinctive names ("who hit error XYZ123", "the thread quoting `<literal>`"). The answer is the few items containing the token, so precision dominates: use `--mode lexical` with the identifying token(s) only.
   - Good: `recall query "XYZ123" --mode lexical --k 5`
   - Bad (padding dilutes the exact token's lexical signal): `recall query "XYZ123 build failure compile error" --mode lexical --k 5`
   - Bad (hybrid's semantic leg buries the literal hit under near-topic items): `recall query "XYZ123" --mode hybrid --k 10`
2. **Enumeration questions** — "every mention of X", "all the times Y came up". The answer is a complete set, so you need the exact term AND full coverage: use `--mode lexical` with the term itself, and do NOT add `--scope` unless the question names a channel — filter-first means an invented scope silently drops every mention outside it.
   - Good: `recall query "kubernetes" --mode lexical --k 15`
   - Bad (invented scope silently loses mentions in other channels; hybrid adds non-mentions): `recall query "kubernetes" --scope <CHANNEL_ID> --mode hybrid --k 15`
3. **Topical / persona questions** — "what does X talk about", "describe X", "summarize the themes in <scope>". The answer may live anywhere in history, so browse's newest-first page may miss older evidence, and recall dominates: use a text-bearing ranked query, and here — and only here — prefer `--mode hybrid` (its lexical leg reliably catches must-match terms while the semantic leg catches paraphrase).
   - Good (ranks over the author's whole history): `recall query "<topical seed words>" --author <AUTHOR_ID> --mode hybrid --k 30`
   - Bad (first page covers newest matches; older evidence needs cursor pages): `recall query --author <AUTHOR_ID> --k 30`
   - Persona questions carry no obvious topical seed. Use the two-step you are already encouraged to do while exploring: first browse or run a broad query to DISCOVER the author's recurring topics, then author a text-bearing ranked query whose text names those topics and DESIGNATE that ranked query as the final invocation. Do not designate the bare browse you used only to explore.
4. **Recency questions** — "most recent N …", "latest …", "what did X post recently". The answer IS the newest items, so use bare no-text browse; when a size-limited page returns fewer than N, follow any returned cursor while exploring. Adding text would switch to a ranked mode, where relevance replaces recency as the sort order and "latest" is no longer guaranteed.
   - Good: `recall query --author <AUTHOR_ID> --k 20`
   - Bad (ranked order is relevance, not recency): `recall query "<topic>" --author <AUTHOR_ID> --mode hybrid --k 20`
   - Mixed recency + topic ("the latest about <topic> in <channel>"): either browse the named scope with a small `--k`, or use a ranked query with the recency-bias flag documented in `--help` — but only when the question genuinely combines both axes.

The hybrid preference in (3) does not generalize. Hybrid is the right default ONLY when the question is topical and recall-dominated; for exact-token, enumeration, and recency questions, hybrid, padded seed text, and invented scopes actively hurt.

## Step 4: Write the output file

Using the Write tool, write ONE file to the absolute path given by the `output` value from the arguments. Its contents must be a single JSON object of this exact shape:

```
{
  "results": [
    {"id": "<question id from the input>", "invocation": "<one verbatim command-line string>"},
    ...
  ]
}
```

Rules:

- Top-level object has exactly one key, `results`, whose value is an array.
- Each array element has exactly two string fields, `id` and `invocation`.
- Every input question `id` appears exactly once in `results`.
- Each `invocation` is exactly one verbatim command-line string, as you authored it into Bash (never the post-shell argv; never wrapper-injected flags or environment).
- Each `invocation` includes `--intent` set to that question's `text` field verbatim.
- Each `invocation` is self-contained: it does NOT carry `--cursor` (a designated paged invocation covers only that page, not the full answer).
- No additional keys, no comments, no prose outside the JSON object.

Write ONLY this output file. Do not write any other file on disk.

## Failure mode

If argument parsing fails (see Arguments) or the input file cannot be read, do NOT write any output file. Report the error and stop. The harness treats the absence of the output file as a hard configuration failure.
