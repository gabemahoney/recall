# Ingester: posters, names, membership and the JSONL connector

Part of the ingester architecture ([ingester.md](ingester.md)): how posters, names and
memberships are recorded (§1e), and the JSONL connector (§1f).

---

## 1e. Posters, names and membership

The recorder is in
[`internal/core/connector_posters.go`](../../internal/core/connector_posters.go)
and the message path; name writes are in
[`internal/store/posters.go`](../../internal/store/posters.go). None of it is
gated by the ingest gate. The schema and lifetimes are in
[ingester-persistence.md §1c](ingester-persistence.md#1c-connector-persistence).

### Creation

- A poster exists for every native ID seen as a poster report, author,
  member or mention. Authors, members and mentions count only from included
  conversations, since core refuses the rest.
- Confirmed non-members create no poster.
- A new poster has no current name and unknown flags until a poster report
  says otherwise.

### Name accrual

- Every non-empty name from a poster report, and every non-empty author name
  at ingest, **accrues** to its poster.
- Names accrue in the compare form `namenorm.Compare` (trimmed, NFC, case
  kept), each with its lookup form `namenorm.Lookup`. A name empty after
  normalization is unknown and never accrues.
- [`internal/namenorm`](../../internal/namenorm/namenorm.go) is the one
  normalization implementation: the store applies both forms on every write
  and lookup applies `Lookup` to queries, so they cannot drift. Matching is
  in [name-matching.md](name-matching.md).
- A known name is not duplicated; only its last-seen time and sequence move.
- An author name accrues when the item is created, never on re-delivery or
  edit.

### Observation times and order

- Name times are `recall`'s core-clock observation times in UTC unix
  seconds, never the source's.
- Every name observation takes the next `observation_sequence` value in the
  same transaction, and all first- and last-seen ordering uses it, so
  same-second observations order correctly and a restart reuses no number.
- A batch of poster reports is one transaction, applied in the connector's
  order, report by report, so every name it carries accrues and the last sets
  the current name.

### The current name

- **Only a poster report sets it**: the name in the most recent report that
  carried one. An empty name leaves it.
- **An author name never sets or changes it**, so backfilling old messages
  can never flip a current name to an old one.
- **A poster with no poster report has no current name**, even with names
  accrued from its messages.

### Renames: A→B→A

Reports naming a poster A, then B, then A leave exactly two entries, A and
B, with A current and A's last-seen sequence after B's, even within one
second.

### Flags

The bot and gone flags take the latest reported value; `FlagUnknown` keeps
the stored one. Where a rule needs a value, unknown counts as not a bot and
not gone (`EffectiveIsBot`, `EffectiveGone` on `core.Poster`).

### Identity

Each poster's one linked identity is its own ID. Posters are never merged by
name, any number may share a name, and nothing in recording looks a poster up
by name. Authors, memberships and name entries reference the poster ID, so a
rename changes only names.

### Membership

`ConnectorInstance.ApplyMembership` applies one successful report in one
transaction:

- **Listed members are current**: a new member gets a row (and its poster is
  created); a known member's last-seen moves forward.
- **Every other row of that conversation is not current**, complete report
  or not; an unknown poster is never stored as current. A current row always
  means "listed by the most recent report applied".
- **The snapshot records a successful attempt** with its time and
  completeness.

Joins and leaves are the current flag flipping; a rejoiner reuses its row,
and members that became current join the observed set for the next poster
refresh. Only the [Cutover Purge](ingester-core.md#cutover-purge) deletes
membership rows and conversation records; posters and names remain
([persistence lifetimes](ingester-persistence.md#lifetimes)).

**A failed read with no report leaves rows unchanged.** The zero report, an
invalid report, or a cycle failing at `StartCycle`, the selection view or
`Conversations` records a failed attempt with its class, and the last
successful snapshot time does not advance, so stale membership shows as stale
and is never cleared by a failure.

**A read that fails part-way applies what it read.**
`ConnectorInstance.ApplyPartialMembership` applies the rows as for a
successful report and, in the same transaction, records the attempt as
failed; the last successful snapshot and its completeness do not change. A
partial view with no members is reported as complete with no members, since
the zero report means "no report".

### Honest limits

These follow from the present-only rule
([ingester.md §1.3](ingester.md#13-report-the-present-recall-keeps-history)); changes
must keep them true rather than paper over them:

- `recall` knows a past name only if it observed it while in use.
- A name's first-seen time is when `recall` first saw it, not when it was
  adopted.
- The author name at ingest is the name the connector knew when it emitted
  the message; for a backfilled message, the name at backfill time.

---

## 1f. The JSONL connector

[`internal/ingest/jsonl`](../../internal/ingest/jsonl/connector.go) is a real
connector over one file in JSONL connector format v1. It implements the full
contract and `ingest.PosterChangeReporter`. `jsonl.New` builds one over a
path; `jsonl.WithPageSize` sets a page's record limit (500 by default). This
section is the canonical statement of the format's mapping and of the
connector's reading and error semantics; configuring an instance is in
[connectors.md](../operator/connectors.md). Format v1
is not the testingester and seed-corpus format
([`testingester/format.go`](../../internal/ingest/testingester/format.go));
they share only JSON Lines framing, and the connector refuses a testingester
corpus.

### The format

- **Lines.** UTF-8, one JSON object per line, LF or CRLF. Blank lines are
  skipped but counted, so line numbers are physical. No comments.
- **Header.** The first non-blank line is exactly
  `{"kind":"header","format":"recall-jsonl","version":1}`; every later line
  is one record of the five kinds below.
- **Strict parsing.** An undefined field, unknown kind, second header,
  missing required field, wrong JSON type, non-RFC 3339 `ts`, unknown
  `conversation_kind` or invalid ID is malformed. JSON `null` counts as
  absent. Every ID follows the native-ID rule
  ([ingester-persistence.md §1b](ingester-persistence.md#poster-ids-and-conversation-references)),
  and conversation and message IDs also the `:` rule.
- **Declared conversations.** A `message`, `edit` or `delete` naming an
  undeclared conversation is malformed. An author, mention or member with no
  `poster` record is not; core creates the poster.

| Kind | Fields | Feeds in the contract |
| ---- | ------ | --------------------- |
| `poster` | `id`; optional `name`, `is_bot`, `gone` | A poster report |
| `conversation` | `id`, `members` (the full current set); optional `name`; `conversation_kind`, required on its first record | The descriptor and its membership report |
| `message` | `conversation`, `id`, `author`, `ts`, `text`; optional `thread_root`, `mentions`, `author_name` | A new message: `ts` its posted time, `text` its raw text, `thread_root` the root's `id` (its thread key), `mentions` native poster IDs |
| `edit` | `conversation`, `id`, `text` | An edit with the new raw text; core decides whether it changes anything |
| `delete` | `conversation`, `id` | A delete |

Repeated IDs in `members` or `mentions` count once.

### The `:` rule

Conversation and message IDs (every record's conversation `id` and message
`id`, the `conversation` field, and `thread_root`) never contain `:`; a record
where one does is malformed. A JSONL external ID is
`<conversation-id>:<message-id>` (`ident.ExternalID`), so with `:` absent
from both parts two different pairs can never compose the same ID. Poster
native IDs may contain `:`, since a poster ID splits at its first `:`.

### Restated state

- **Posters.** A later `poster` record changes only the fields it carries;
  an empty `name` counts as omitted, and an unstated flag is unknown.
- **Conversations.** A later record's `members` replaces the whole set, so
  JSONL membership is always complete. An omitted or empty `name` and an
  omitted `conversation_kind` keep their values.
- **No timestamps** on `poster` and `conversation` records; times are
  `recall`'s observation times.
- **Included set**: every declared conversation, in declaration order.
- **Poster reports.** Each `poster` record read queues one report of the
  poster's state after it; `ChangedPosters` names them and `Posters` reports
  them in file order, so a rename and rename back in one cycle accrue both
  names and leave the first current. A rebuild queues one report per poster,
  of its current state. A poster with no record is never reported, so it has
  no current name.

### Author name at ingest

A message's `author_name` when non-empty; otherwise the author's current name
from the `poster` records before it in the file, or none. It depends only on
the message's place in the file, so a rebuild or re-read resolves the same
name.

### Reading

- **Resumes from a position.** The connector keeps in memory a view of the
  file so far (posters, declared conversations and members, an index of every
  `message`, `edit` and `delete` record). A position is a byte offset at a
  line boundary with a fingerprint: a hash of the file's first 4 KiB and of
  the 256 bytes before the offset. Each `StartCycle` parses only what was
  appended since.
- **A line still being written waits**: a final line without its newline is
  read only when it already holds a complete JSON value.
- **Every successful read is a fresh snapshot**: each such cycle reports
  every conversation's complete membership, appended records or not.
- **Cursors.** Each conversation's cursor is a position: the end of its last
  delivered record, or of the cycle's read. `Fetch` serves its records from
  the cursor to the end of the cycle's read, re-reading each from the file. A
  cursor whose fingerprint does not match is served from the start.
- **Restart.** The first cycle rebuilds the view from the whole file but
  re-emits no message, since the stored cursors still match; it is also a
  full poster refresh.
- **Shrink and replacement.** The file is re-read from the start, and the
  view rebuilt, when another file was renamed over the path, it is shorter
  than the position, or the fingerprint no longer matches (a rewrite in place
  that is not shorter). Cursors no longer match either, so records are
  delivered again from the start; idempotent re-delivery creates nothing for
  held messages and detects changed text as an edit. A message the new file
  no longer holds stays stored (only a `delete` record removes an item), and
  an undeclared conversation stops being included.
- **Limit: a re-read replays history in file order.** A message edited later
  is briefly re-delivered with its original text, and a deleted one briefly
  re-created; the end state is correct, at the cost of extra chunk and embed
  work.
- **Limit**: a rewrite in place at least as long as the position that leaves
  both hashed regions unchanged reads as an append.
- **A file that changes during a cycle**: a record that no longer reads as
  indexed fails that conversation's `Fetch` with `source_unavailable`; the
  next cycle re-reads.

### JSONL errors

Health details hold a line number and a fixed reason (the `Reason*`
constants in [`format.go`](../../internal/ingest/jsonl/format.go)), never a
value read from the file.

| Condition | Class and health detail | What is applied |
| --------- | ----------------------- | --------------- |
| The file is missing, unreadable or not a regular file | `source_unavailable`, from `StartCycle` | Nothing; every included conversation's snapshot records a failed attempt, so membership goes stale as in any outage. The view is kept |
| The file is empty or all blank | `malformed_source`, `missing header`, from `StartCycle` | Nothing; the view is discarded and the cycle stops |
| The first non-blank line is not a v1 header (a testingester corpus included) | `malformed_source`, `line N; unknown format`, from `StartCycle` | As above |
| The header names another version | `malformed_source`, `line N; unsupported version`, from `StartCycle` | As above |
| A record after the header is malformed | `malformed_source`, `line N; <reason>`, from `EndCycle` | Every record before line N, nothing at or after it |

**A malformed record stops ingest at its line**, a part-way failure
([ingester.md §1.1](ingester.md#11-the-connector-contract)):

- Records before it are applied (posters, conversations, membership and,
  through `Fetch`, messages, edits and deletes); nothing at or after it, so a
  conversation declared only after it is not newly included.
- Every `Membership` returns its report with the error, so rows are applied
  but each attempt is recorded as failed.
- **Carried conversations.** When a re-read from the start stops at a bad
  line, every conversation listed by the last cycle that read the file and
  not reached by this read stays listed with its previous name and kind: its
  `Membership` returns no report with `malformed_source`, and its `Fetch`
  returns the error. It stays carried through further failed reads (a header
  failure in between included) until a successful read lists only what the
  file declares.
- `EndCycle` returns the error, so health is `malformed_source` with the line
  and reason.
- The position stays at the bad line, read again each cycle: fixed in place,
  the next cycle resumes there; replaced, it re-reads from the start. Nothing
  is duplicated, and once a cycle succeeds the instance is healthy again.
- **Limit: a restart against a broken file.** The previous list lives in
  memory, so the first cycle after a start carries nothing: a conversation
  declared after the bad line stops being included until the file is fixed.
  Its rows are kept, and its snapshot goes stale.
