---
name: recall-search
description: Answer a question about past conversations (Slack messages, threads, who said what, when) with one well-chosen `recall query` call. Use when the user asks what was said, decided, mentioned or worked on, by whom, or when.
---

# recall-search

`recall` indexes past conversations. Your goal: answer the user's question with
**one** well-chosen read-only `recall query`, cursor pages as needed, and at
most one justified fresh-query follow-up. Every extra call costs time and
context; pick the shape up front.

## Invocation rules

- Binary: `~/.local/bin/recall` (the live `recall serve` is on `127.0.0.1:7318`).
- Read-only: use `recall query`, `recall fetch` for omitted message text,
  and `recall poster lookup` if a name is ambiguous. Never run `recall annotate`, `recall supervise` or
  `recall secrets`. Never read recall's secrets file. Annotate is
  admin-only: bots are read-only on messages and never annotate.
- In a sandbox, query (including cursor pages) and poster lookup can use
  read-only state access.
  A dropped-log diagnostic on stderr leaves the query result valid. If state
  prerequisites fail, ask the operator to prepare it with write access.
  CLI fetch still requires writable state; use MCP `recall_fetch` when the
  sandbox denies it.
- **Declare the caller on every call** with your own poster ID:
  `--principal work:U0EXAMPLE01`. Without it a connector deployment
  refuses with `caller identity missing`; an unknown ID gets `caller not
  recognized`. You only see conversations your poster is a member of.
- **Always pass `--intent "<the user's question, verbatim>"`** on a fresh query.
  It has no ranking effect; it records why the query ran (and is required on
  the MCP `recall_query` tool).
- One command per shell call, absolute path, no `cd`. Add `--json` when you need
  fields (`total_matching`, `matched_posters`, `cursor`, `timestamp_range`,
  `conversation_name`, `conversation_kind`).

## Step 1: pick the mode from the question

If a refusal or status contains this exact reason:

> semantic search is off: no embedder is configured; browse and lexical are served; to turn it on, install an embedder and set semantic_search: on in model_config.yaml

use lexical (or browse) for every question while off. Never retry semantic or
hybrid, and say in the answer that only lexical retrieval was available.
This overrides the table, follow-ups and examples below: their semantic/hybrid
advice applies only when semantic search is on.

Separately, `embedding backend unavailable` means an embedder outage while
semantic search is on; use the existing lexical follow-up below.

| Question shape | Query shape | Why |
|---|---|---|
| Named project term / feature, often capitalized ("Topics", "Waggle"); "do we have X?", "what about X?" | `"<Term>" --mode lexical`, bare word, **first**, before reading code or docs | A name, not a topic. These usually ask about a past request or decision; padding the name with extra words in hybrid buries it |
| Exact token / ID / error code / literal string | `"<TOKEN>" --mode lexical`, token alone | Extra words dilute BM25; hybrid's semantic leg buries the literal hit under near-topic items |
| "Every mention of X", "all the times Y came up" | `"<term>" --mode lexical`, **no** `--scope` the question didn't name | Filters exclude silently; enumeration needs full coverage |
| Topical / persona: "what does X talk about", "what did we decide about Y" | `"<topic seed words>" --mode hybrid` (+ `--poster`/`--author`) | Lexical leg catches must-match terms, semantic leg catches paraphrase |
| "Most recent N", "latest", "what did X post recently" | **no text** (browse) + filters, `--k N` | Browse is newest-first; ranked order is relevance, not recency |
| "What are we working on right now" (topic + recency) | hybrid text + `--half-life-days 14` | Decay favours recent hits but still ranks; ignored if `--after`/`--before` set |

Key mechanics:

- **No text = browse = newest-first, at most `--k` per page.** Older matches
  need paging, however on-topic. The table ends with
  `--- showing newest N of TOTAL matching` (`total_matching` in JSON). If TOTAL
  ≫ N and the question is topical, you used the wrong shape: add query text.
- **Ranked modes are filter-first.** Every filter narrows the population
  *before* ranking, and ranking then spans that population's entire history.
- Text with no `--mode` is semantic. Prefer naming the mode explicitly.
- `--mode browse` with text ignores the text.

## Step 2: filters (all ANDed)

- **People.** `--poster "<name or poster ID>"` matches any name the poster has
  ever had (exact, case/accent-insensitive) and reports `matched_posters`
  (`--- matched posters:` line). Empty → no poster matched: retry with
  `--author <exact ID>` or resolve with `recall poster lookup "<name>"`. Several
  matches → pick one `poster_id` and pass it as the `--poster` value. Use
  `--author <ID>` directly when you already hold the exact author ID.
- **Place.** `--scope <conversation ID>` (e.g. `C0EXAMPLE01`) only when the
  question names the conversation. `--source <instance>` restricts to one
  connector instance: an instance name, never a kind.
- **Time.** `--after`/`--before` take RFC3339 (`2026-09-01T00:00:00Z`),
  inclusive. Use them when the question names a window ("last week", "in
  September"); resolve relative dates against today's date.
- **Metadata.** `--filter <key>[=<value>]` (repeatable): `mentions=<poster ID>`
  (who was @-mentioned), `thread_key` (threaded messages), `conversation_kind=dm`,
  bare key = key present. Matches ingest metadata or annotations.

## Step 3: size k

- Default `--k 25`; max 1000. Each page has at most k results.
  `--max-total` (default 100) caps the result count across the whole cursor chain.
- Exact token: `--k 5`–`10`. Most recent N: `--k N`. Persona/topical: `--k 30`.
  Enumeration: `--k 50`+ and raise `--max-total` if you need more than 100.
- A chunk envelope (several adjacent messages) counts as one result.

## Step 4: read the output

Results are bounded excerpts: text contains at most 2,000 Unicode characters; shortened text carries text_truncated: true and text_full_length (the original character count). When text_truncated: true omits needed text, use recall fetch (MCP recall_fetch) with the item_id values from the result's constituents, or matched_constituents for matching messages only. Pages contain at most k results and 20,000 rendered Unicode characters, including the cursor; a page whose required metadata alone exceeds the cap is returned whole, with result text emptied as needed. Follow the returned cursor while has_more is true; max_total counts results across the chain. If a client saves an oversized result to a file, it is still a result to read, not a failed search.

- Table rows: `TIMESTAMP SCOPE AUTHOR TEXT ITEM`. Chunks show a time range.
- Use `--json` to read the excerpt beyond the table's short preview. IDs,
  references and time spans still describe the whole result.
- JSON/MCP `conversation_name` and `conversation_kind` identify the conversation
  at ingest without a status call. Later renames or privacy changes are not
  reflected; unknown names are absent. Constituents carry their own values.
  Chunks carry the pair only when all constituents agree, including absent
  names. Fetch returns each message's values.
- **`--- posters by item:`** maps each row's ITEM to its authors:
  `<poster ID> (at ingest "<name then>"; current "<name now>")`. Chunk rows have
  no single AUTHOR, so this block is how you attribute them. Quote
  `current` when naming people; `at ingest` can be an older name.
- In JSON, `matched_constituents` lists the messages that actually matched or
  passed filters; `constituents` includes surrounding context. Count hits from
  `matched_constituents`.
- Scores: lexical/semantic are ≤ 0 (closer to 0 is better); hybrid is a small
  positive RRF score. Browse score is always 0. Don't compare across modes.
- Trailers: `--- more results available; resume with --cursor <token>`,
  `--- (no more results)`, or `--- delivery budget (max-total) reached` (raise
  `--max-total` and re-run if you need completeness).

## Paging

Continue with `--cursor <token>` **alone** (plus `--principal`, `--json`).
Adding any fresh flag (`--k`, `--mode`, `--intent`, text, filters) is rejected:
`--cursor is exclusive with fresh-query parameters; remove: --k`. Page for
enumeration, to reach the requested N newest results, or when the answer
continues; for "top" answers the first page may suffice. A size-limited page
can contain fewer than k results; follow any returned cursor as needed.
Query paging returns more results. To read omitted text from an earlier
excerpt, use `recall fetch <item-id>... --json` with its constituent IDs,
then `recall fetch --cursor <token> --json` while that fetch has more.
Declare the caller on every fetch call too. Fetch reads a held result;
it is not a fresh search.
If `has_more` is false there is no cursor.

## When one fresh-query follow-up is justified

While semantic search is off, use lexical for the text-bearing follow-ups
below and do not retry a refused semantic/hybrid cursor. Each fresh query
includes `--intent` and the needed filters, without `--cursor`.

1. Browse returned `showing newest N of TOTAL` with TOTAL ≫ N on a topical
   question → re-run with text and `--mode hybrid`.
2. `matched_posters` is empty or lists several posters → resolve, re-run once.
3. Lexical returned nothing for a paraphrased concept → re-run `--mode hybrid`.
4. Persona question with no obvious seed words → one browse of the person to
   discover topics, then one hybrid query seeded with those topics.
5. `embedding backend unavailable` → semantic/hybrid are down; re-run as
   `--mode lexical` (hybrid never auto-downgrades).
6. A result has `text_truncated: true` and omits evidence needed to answer →
   fetch its `constituents` item IDs (or `matched_constituents` for matching
   messages only), following the fetch cursor as needed. This reads the held
   result and does not use the fresh-query follow-up.

Otherwise answer from what you have and say what the query covered (mode,
filters, window, result count).

## Worked examples

```bash
# 1. Exact token — "Who hit ECONNREFUSED, and when?"
~/.local/bin/recall query "ECONNREFUSED" --mode lexical --k 10 \
  --intent "Who hit ECONNREFUSED, and when?" --principal work:U0EXAMPLE01

# 2. Enumeration + paging — "Every mention of the embedder"
~/.local/bin/recall query "embedder" --mode lexical --k 20 --max-total 200 \
  --intent "Every mention of the embedder" --principal work:U0EXAMPLE01
~/.local/bin/recall query --cursor <token> --principal work:U0EXAMPLE01

# 3. Persona — "What does <Name> talk about?"
~/.local/bin/recall query "<topic seed words>" --poster "<Name>" --mode hybrid \
  --k 30 --intent "What does <Name> talk about?" --principal work:U0EXAMPLE01

# 4. Most recent N — "Last 10 messages in <channel>?"
~/.local/bin/recall query --scope C0EXAMPLE01 --k 10 \
  --intent "What were the last 10 messages in <channel>?" --principal work:U0EXAMPLE01

# 5. When, bounded window — "Which day in mid-September did the embedding sidecar move to the GPU?"
~/.local/bin/recall query "GPU embedding sidecar" --mode hybrid \
  --after 2026-09-15T00:00:00Z --before 2026-09-25T23:59:59Z --k 15 \
  --intent "Which day in mid-September did the embedding sidecar move to the GPU?" --principal work:U0EXAMPLE01
#    Answer from the earliest relevant TIMESTAMP, not the top-ranked row.

# 6. Topic + recency — "What are we working on right now?"
~/.local/bin/recall query "current work priorities next steps" --mode hybrid \
  --half-life-days 14 --k 20 --intent "What are we working on right now?" \
  --principal work:U0EXAMPLE01
```

Anti-patterns: `"ECONNREFUSED build failure error" --mode hybrid` (diluted, buried);
`--author <ID> --k 30` with no text for a persona question (newest-first page);
`"<topic>" --mode hybrid` for "latest" (relevance order); an invented `--scope`
on an enumeration (silently drops other conversations).
Answering "Do we have Topics?" from repo docs, then `"topics feature list browse topics" --mode hybrid`
(missed; bare `"topics" --mode lexical` found the request at once).

## Topic input limits

When a task separately authorizes Topic writes, CLI `topic add`/`remove` and
MCP `recall_topic_add`/`recall_topic_remove` take at most 500 supplied values;
`topic alias-add`/`alias-remove` and `recall_topic_alias_add`/
`recall_topic_alias_remove` take at most 500 supplied aliases. Count duplicates
and no-ops, including missing targets. CLI positionals plus file or standard
input form one list. Keep raw text within 1 MiB as well. Split larger lists
into explicit calls within both bounds; each call is independently atomic.
Delete and merge are exempt, and alias changes can re-embed more than 500
existing values. For sizes and validation details, run `recall topic add --help`,
`recall topic remove --help`, `recall topic alias-add --help`, or
`recall topic alias-remove --help` for the operation you need.

## Authorized Topic writes and retries

When a task separately authorizes Topic writes, declare your caller on each
CLI call or use your configured MCP identity. Successful results describe the
state at that attempt's atomic completion:

| CLI / MCP write | Successful result |
|---|---|
| `topic add` / `recall_topic_add` | Only `outcomes`, one `stored` per supplied value. |
| `topic remove` / `recall_topic_remove` | Only `outcomes`, one `not_stored` per supplied value, including missing Topics. |
| `topic delete` / `recall_topic_delete` | Only `state: absent`, including an already-missing Topic. |
| `topic alias-add` / `recall_topic_alias_add` | Only `outcomes`, one `set` per supplied alias; a missing addressing Topic gives one `not_set` per input, meaning the addition was not achieved. |
| `topic alias-remove` / `recall_topic_alias_remove` | Only `outcomes`, one `not_set` per supplied alias, including a missing addressing Topic. |
| `topic merge` / `recall_topic_merge` | Only `outcome: merged` if both keys currently identify the same live Topic; otherwise `outcome: not_found` and `missing: into_key`, `from_key` or `both`. |

List entries preserve supplied order and duplicates. CLI text has only
`POSITION`/`OUTCOME` rows for list writes, `state: absent` for delete, and
`outcome` plus applicable `missing` for merge. Use `--json` for the exact
objects; MCP text and structured content carry the same objects. There is no
creation/deletion flag, change count, duplicate-history outcome, request ID or
receipt to recover a lost result.

With unchanged relevant state, repeat the same request to obtain the same
result without extra values, key changes, usage charges or embedding work.
Every attempt checks authorization and resolves keys in the current owner's
state. An intervening write can require reassertion under normal caps and
conflicts; a deleted or reassigned key addresses its current Topic. Add can
recreate a missing Topic; the other writes never create one. Last-value removal
still deletes its Topic. Removing the addressing alias leaves any surviving
Topic and keys belonging to another Topic untouched; last-key refusal remains.
A merge repeat confirms the current live survivor through inline retirement or
deferred cleanup; it cannot report success for missing or reassigned keys from
old merge information.

The stdio bridge reconnects and retries all six writes once after a connection
failure, with unchanged arguments and caller declaration. It does not retry
ordinary tool refusals or caller cancellation. If both attempts fail at the
connection level, neither a rollback nor a noncommit is established; inspect
current state with authorized `topic get`, `list` or `usage` calls as needed,
then repeat the intended request under the current-key rules. Direct CLI and
HTTP MCP callers can repeat unchanged arguments too. Request end still cancels
unfinished MCP writes; abandoned staged work publishes nothing and follows the
owner lease's release or recovery rules.

For full installed help, run `~/.local/bin/recall topic <operation> --help`
with `add`, `remove`, `delete`, `alias-add`, `alias-remove` or `merge`.
Keep both input bounds from the section above: 500 values of 1 KiB fit the
text bound, while only 256 default-maximum 4 KiB values fit. Filling a
25,000-value allowance needs at least 50 calls, or 98 at 4 KiB, subject to
storage and other caps. Each explicit chunk is independently atomic.
