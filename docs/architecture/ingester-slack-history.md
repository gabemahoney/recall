# Ingester: Slack history, threads and the rescan

Part of the ingester architecture ([ingester.md](ingester.md)), continuing
[ingester-slack.md §1k](ingester-slack.md#1k-the-slack-connector): how it
maps messages, walks history, follows threads, and re-reads for edits and
deletes. Operator settings for the horizon, D and the rescan are in
[slack-connector.md](../operator/slack-connector.md).

---

### Messages: mapping and the fetched count

Each Slack message maps to one contract message
([`slackconn/mapping.go`](../../internal/ingest/slack/slackconn/mapping.go)):

- **IDs.** The message ID is its `ts`, the conversation the channel's native
  ID, and the external ID `channelID:ts` from `slack.ExternalID`.
- **Thread root.** A reply's root is its `thread_ts`; a message whose
  `thread_ts` equals its `ts` is a root. Slack gives a parent a `thread_ts`
  only at its first reply, so a message fetched earlier has no root, and core
  re-keys it as a late root when that reply is stored, which is not an edit
  ([ingester-chunk-worker.md, Thread keys](ingester-chunk-worker.md#thread-keys)).
- **Author** through the directory
  ([ingester-slack.md, Attribution and the author name](ingester-slack.md#attribution-and-the-author-name)); **text**
  the raw source text; **mentions** the user IDs it mentions, each once, in
  order of first mention.

**One definition of "skipped".** The closed skip list of subtypes and the
no-content rule (no text, such as a file-only post) are one exported
predicate, `slack.IsSkippedMessage`, which `slack.MapNewMessage`, the test
and eval corpora's mapper, also uses. A skipped message is never emitted,
stored or counted, and it is the only exclusion from the fetched count, so
fetched equals stored when nothing is lost.

A `ts` or `thread_ts` that does not parse fails the conversation's step as
`malformed_source`, naming the method, never the value. A reply also sent to
the channel appears in history and its thread with one `ts`, so core stores
and counts it once.

### Channel history: the walk

Backfill and every later cycle read a conversation as a **walk** over
history, newest first
([`slackconn/history.go`](../../internal/ingest/slack/slackconn/history.go)):

- **One `Fetch` is one step**: one `conversations.history` page, or every
  `conversations.replies` page of one queued thread. History pages send
  explicit `oldest` and `latest` bounds, the next page's `latest` being the
  previous page's oldest `ts`, so the walk never depends on order within a
  page. Slack's paging cursor is used only inside one thread's fetch and
  never stored.
- **The cursor is the walk**: version-1 JSON holding the high-water mark (the
  newest history `ts` fetched), the walk's bounds, the queued threads, and
  any rescan or older-band re-read in progress. The runner stores it only
  after the step's messages, so a restart resumes with no gap or duplicate.
  Message mapping and the cursor are independent of Reader Key.
- **The budget**: a step is a whole thread, so a backfill cycle can overrun
  its budget by one thread.
- **A deleted thread** (`thread_not_found`) yields nothing and leaves the
  queue, and its mark moves to the parent's `latest_reply`, so it is not
  asked for again until that advances.

### Backfill

A conversation with no cursor is backfilled over its **full history**, as far
back as Slack returns it: every unskipped top-level message, and every
thread's replies **whatever the parent's age**. When history is exhausted and
no thread is queued, the walk reports `CaughtUp`. The newest `ts` read becomes
the high-water mark, so a message posted during backfill is picked up by the
next cycle. A reply also sent to the channel is emitted from history and
again with its thread, because suppressing one copy could lose it when its
root is not in history; the cost is one `unchanged` outcome.

### Each later cycle: the newest D

Once backfill is complete, each cycle starts a **pass**: a walk over the
newest D (`thread_reread_window`), up to now. When the high-water mark is
older than D (after downtime), the pass reads back to the mark instead, so
every newer top-level message is read whatever its age. An interrupted pass
resumes from its stored cursor.

**The emission rule.** A pass emits only messages recall has not fetched:

- top-level messages newer than the high-water mark, each new parent with
  all its replies;
- for an already-fetched parent inside D, the replies newer than its mark,
  fetched only when Slack's `latest_reply` has moved past the mark (an
  unmoved parent costs no `conversations.replies` request). A parent with
  replies and no mark gained its first reply after it was fetched: its
  replies are fetched and core re-keys it as a late root;
- a reply also sent to the channel, newer than the high-water mark, whose
  root lies before D, unless the root's mark already covers it.

The per-cycle path never re-delivers a fetched message, so it never sees an
edit or delete; the trailing rescan does (below). Edit and delete semantics
then live in one place, no edit inside D is counted twice, and no cycle
hashes D's worth of messages.

**D and the horizon.** `thread_horizon` defaults to 30 days; D defaults to
the effective horizon and never exceeds it. At the defaults every thread
inside the horizon is followed every cycle; with D lower, the rest of the
horizon is followed once per `rescan_period` (the older band, below).

### Thread state: the mark

Per-root thread state ([ingester-persistence.md §1c](ingester-persistence.md#per-root-thread-state-012))
records each root's **mark**: the newest reply recall has fetched. The
connector reads thread state through core's `ingest.ThreadTracker` and
`ingest.ThreadState`, never through the store.

- **Skipped replies included**, so a thread whose newest reply is skipped is
  not re-fetched every cycle. A fetch with nothing newer leaves it, except:
- **A whole-thread read moves it to `latest_reply`.** When a fetch read the
  whole thread (last page reports no more, or `thread_not_found`) and the
  parent's `latest_reply` is newer than anything fetched, its newest replies
  were deleted or are no longer served, so the mark moves to `latest_reply`
  and the thread waits for it to advance. Queued threads carry
  `latest_reply`, so this survives a restart. Not when paging stopped early
  (unread replies could remain), nor when `latest_reply` is past the
  request's `latest` bound (recall's clock behind Slack's).
- **It moves only after its replies are stored**, recorded by the runner with
  the step's cursor in one transaction, so a gate refusal, failed step or
  crash never moves it past a storable reply, and it never moves backwards.
- **Only roots inside the horizon** (measured when the walk began) have one;
  when a walk ends, roots that left the horizon are pruned (thread state
  only, never items).

### The horizon gap

After backfill, a new reply to an already-fetched parent older than the
horizon is **not tracked**: no pass or band reaches that parent, and its
thread state is pruned. It reaches recall only if also sent to the channel.
This is an accepted invariant: Slack reports thread activity only on the
parent's history entry, so following every old thread would mean re-reading
all history, a cost without bound. D bounds each cycle's reads and the
horizon each period's, and backfill still fetches every thread once.

### The trailing rescan

The rescan re-delivers fetched messages and replies posted inside
`rescan_window` to detect edits and deletes
([`slackconn/rescan.go`](../../internal/ingest/slack/slackconn/rescan.go)). It
requires both `Config.RescanWindow` and `Config.RescanPeriod`; serve sets both.

- **What it re-reads**: history over one range, from the rescan's start minus
  `rescan_window` (rounded up to a whole second) to one minute before the
  rescan began, on a whole second; then the replies in that range of every
  thread whose root is inside the horizon and either has a latest fetched
  reply inside the window (older parents included) or was found by the
  rescan's own pages (a tombstoned parent included).
- **Schedule.** Each included conversation, channels and DMs alike, once per
  `rescan_period` from the start of its last finished rescan, on the injected
  clock. A due rescan runs in the polling step, right after that
  conversation's pass, as further `Fetch` steps, the last reporting
  `CaughtUp`. Never during backfill. The schedule is in memory (the first
  rescan after a start is due at the first pass, so a restart only brings it
  sooner); progress is in the cursor, so an interrupted rescan finishes later.
- **Edits by the raw-text hash.** Every unskipped message read is
  re-delivered and core decides
  ([ingester-core.md, Connector edit detection](ingester-core.md#connector-edit-detection)): an
  unchanged one queues nothing, a changed one is one edit (re-rendered with
  current names), one `recall` does not hold is stored as new.
- **Deletes by absence.** Each range read completely goes with its page as a
  presence report. A range is complete only when Slack answers `has_more`
  false and no `next_cursor` (a cursor with `has_more` false is followed).
  Each history page reports the whole seconds it read completely as a
  top-level range, and each thread its replies in the window as a thread
  range; core deletes the unnamed items
  ([ingester-core.md, Presence-derived deletes](ingester-core.md#presence-derived-deletes)). A
  tombstoned parent is skipped, so its item is deleted and its replies kept;
  a `thread_not_found` thread is an empty thread range, deleting its stored
  replies in the window, not a conversation error.
- **An interrupted pass derives no deletes.** A failed step reports nothing
  for its unfinished part and is redone; a thread whose paging ends early
  reports no range. HTTP 429 and decoded `ratelimited` both establish a
  [per-Reader, per-method hold](ingester-slack.md#one-client-counted-and-paced)
  and return immediately. Subsequent routing follows
  [Reader choice and failover](ingester-slack.md#reader-choice-and-failover).
- **The fetched count** drops once per delete; a re-delivery adds nothing.
- **When a change is reflected**: normally within about one `rescan_period`
  plus one `cycle_interval` (17 minutes at the defaults), when
  [cycles fit their interval](ingester-slack.md#cycle-timing). The range ends
  a minute before the rescan began, so a message posted mid-read is never
  inside a reported range; the per-cycle path fetches it and the next rescan
  covers it.
- **Counted and gated**: every request goes through the client and its
  counts; messages and `ingest.PresenceReport` reports pass the ingest gate.
  The runner's authentication stop and per-conversation isolation also cover
  the rescan. A gate refusal or a page core cannot store leaves its unfinished
  part unreported for a later cycle.

**Gaps, accepted** (nothing is ever deleted wrongly):

- The trailing rescan does not cover messages older than `rescan_window`.
  Outside it there is no general edit/delete scan; incidental
  [older-band re-delivery](#older-band-fallback) can still apply edits.
- Replies under a parent beyond the horizon are never rescanned.
- A second holding a full page (200) of history messages is never read
  completely, so a delete inside it is missed.
- A history page saying there is more but returning nothing in bounds ends
  the history pass without a report for the unread part (missed until the
  next rescan); earlier ranges stand and the thread pass still runs.

### Older band fallback

With D below the horizon, each pass re-reads only the newest D, and the rest
of the horizon, the **older band**, is re-read once per `rescan_period`
([`slackconn/band.go`](../../internal/ingest/slack/slackconn/band.go)).
**Lag gives way, never coverage**: every thread inside the horizon stays
followed; only latency for threads older than D changes.

Expected timings when cycles fit `cycle_interval`; see
[cycle timing](ingester-slack.md#cycle-timing) for delays.

| A new reply to an already-fetched parent | Becomes findable |
|---|---|
| inside D | within one `cycle_interval` (the pass) |
| between D and the horizon | within one `rescan_period` plus one `cycle_interval`, about 17 minutes at the defaults (the band) |
| beyond the horizon | never, unless also sent to the channel ([The horizon gap](#the-horizon-gap)) |

- **Inert by default**: with D equal to the horizon there is no band and no
  extra request; a band left in a cursor from a shorter D is dropped at the
  next pass. Both rescan settings zero (`Config.RescanWindow` and
  `Config.RescanPeriod`) also disable band requests. Serve always sets both.
- **What it re-reads**: history strictly between the horizon's start and D's
  start, measured when the band began, newest first, paged like every walk;
  then the replies of every parent there whose `latest_reply` moved past its
  mark, or that has replies and no mark. Paging ends as the rescan's does.
- **What it emits**: unfetched messages, by the pass's emission rule. A
  history page emits nothing (the pass already read back to the high-water
  mark); a thread step emits replies newer than the mark and then moves it.
  It emits no presence reports and provides no general edit/delete scan;
  that is the rescan's job. It can re-deliver a channel-broadcast reply under
  a band root, which the pass emitted without moving the mark, or threads a
  resumed band re-fetches below the current horizon. Core treats unchanged
  text as `unchanged` and changed text as an edit.
- **When it runs**: on the rescan's schedule, after the pass, its steps
  before the rescan's; never during backfill. Band first because, with D
  shorter than `rescan_window`, the rescan re-delivers a band reply without
  moving its mark, and a later band would fetch it again.
- **A failed step resumes with its bounds**: the cursor is unchanged and the
  band resumes next cycle after the pass, so it may read below the current
  horizon (by a cycle, or after downtime by up to the horizon minus D). It
  then re-fetches threads whose marks the pass pruned, storing marks the next
  pass prunes again; the emission rule above applies.
- **Counted** like every request.
- **Recall never tunes itself.** Nothing changes D, the horizon or the pacing
  automatically; a configuration over budget still runs under the
  [enforced cap](ingester-slack.md#one-client-counted-and-paced),
  and the operator measures the fit from the counts. Status shows the horizon
  and D to every caller; there is no separate flag for the band.
