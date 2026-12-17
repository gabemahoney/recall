# Connector deployments

A state directory is a connector deployment once a connector instance has been
configured in `connectors.yaml`, enabled or not. It stays one: removing the
file or its instances never returns it to open mode (see the
[A connector deployment is permanent](../operator/connectors.md#a-connector-deployment-is-permanent);
[read-path-visibility-modes.md](../architecture/read-path-visibility-modes.md)
covers the mark, the refusal order and its rationale). Without connectors
(open mode) nothing here applies.

A connector deployment is **enforced** unless a valid `visibility.yaml` says
`enforce: false`, which makes it **disabled** ([Disabled mode](#disabled-mode)).
`visibility.yaml`, its keys and how to recover from a missing or invalid one
are in [`visibility.yaml` and bot onboarding](../operator/visibility.md).

## The access gate

Every message read (`recall query` / `recall_query` in every mode, and
`recall fetch` / `recall_fetch`, fresh or continued) and every
[membership read](membership.md) passes one access gate
first. An annotate passes its [admin-only check](query.md#recall-annotate)
first, so only admin reaches the gate. The gate takes the caller's
[declaration](surfaces.md#caller-declaration), and the first step that applies
decides:

| Step | Condition | Outcome |
|------|-----------|---------|
| 1 | A config problem: `connectors.yaml` is invalid, or missing while the database holds instance data; `visibility.yaml` is invalid; or the pair breaks the cross-file rule | Refused with the config-problem text, for every caller, admin included: `connectors config "<path>" invalid: <problem>` or `visibility config "<path>" invalid: <problem>`, followed by ` (key <key>, line <n>)` with whichever of the two apply, or, for a name-permanence problem, by ` (instance "<name>"); <what to do instead>`; or, for the pair, the cross-file text. The problems are listed under [Connector deployment status](status.md#connector-deployment-status). |
| 2 | The admin secret's state is `present` and the declaration equals the admin secret | Proceeds as [admin](#admin): the read, annotate or membership read runs over everything. |
| 3 | `visibility.yaml` is missing | Refused: `visibility config missing` |
| 4 | Nothing is declared | Refused: `caller identity missing` |
| 5 | The declaration is not an accepted caller | Refused: `caller not recognized` |
| 6 | Otherwise | Proceeds for the accepted caller, over its visible conversations only ([Read scoping](#read-scoping)). |

A declaration is an accepted caller only when it is a well-formed poster ID
(`<instance>:<native-id>`, such as `work:U0EXAMPLE01`) of an instance
configured in `connectors.yaml`, recall has a record of that poster, the poster
is not known to be gone, and it is a bot or is listed in `human_callers` in
`visibility.yaml`. So `caller not recognized` covers a malformed declaration,
an unconfigured instance, an unknown or gone poster, a poster that is neither
a bot nor a listed human (an unknown bot flag counts as not a bot), and a
wrong admin secret, all with one text. Grants never make a poster accepted.

In disabled mode only step 1 applies and every other call proceeds over
everything. Under a config problem the mode is undetermined and step 1
applies, even in a directory that was never a connector deployment.

## Read scoping

An accepted caller reads only its visible conversations: those its poster is
currently a member of according to a fresh membership report, plus its
`grants`, minus its `denies`. Conversations with stale or never-reported
membership, items with no conversation, and items of no connector conversation
(such as legacy Slack items, source `slack`) are visible to admin only. A
membership change applies on the next call, including a fetch continuation
([fetch visibility and changes](fetch.md#pieces-and-continuation)). On both surfaces:

- **Invisible looks nonexistent.** A query whose `source` and `scope` name an
  invisible conversation returns the same empty page as a nonexistent one.
- **Query counts are visible counts.** `has_more`, `more_beyond_budget` and
  `total_matching` describe visible query results only; nothing reveals
  invisible results.
- **A member of nothing sees only its grants**, and with no grants gets empty
  query pages.
- **Cursors carry no visibility.** A continued page is evaluated for whoever
  presents the cursor, under that caller's visible set at that moment
  ([Cursor binding](pagination.md#cursor-binding)).

Admin, and every caller in open and disabled mode, reads everything. Read
scoping prevents inadvertent cross-bot visibility; it is
[not a defence against a hostile bot](#visibility-is-not-a-defence-against-a-hostile-bot).

## Disabled mode

With `enforce: false` in a valid `visibility.yaml`, every caller, declared or
not, reads everything and sees every conversation's membership.
[Annotate](query.md#recall-annotate) still requires admin. The operator is
told every time, with one fixed line:

```
visibility enforcement is disabled (enforce: false in visibility.yaml): every caller sees everything
```

- **`recall serve`** writes it on stderr at every start, after
  `recall serve: `.
- **CLI reads** (`recall query` and `recall fetch`, fresh or continued,
  `recall poster list|get|lookup`,
  `recall poster conversations` and `recall conversation members`) write it on
  stderr after `recall: `. stdout and `--json` output are unchanged.
- **`recall annotate` and `recall status`** write no stderr line; status
  carries the warning in its output (mode `disabled` and `mode_warnings`, see
  [Connector deployment status](status.md#connector-deployment-status)).
- **MCP tool results** carry no warning; `recall_status` shows the mode.

## Admin

Admin is the operator's caller, recognised only by the admin secret, a value
the operator keeps in recall's secrets file (see the
[Secrets file and admin](../operator/secrets.md)); there
is no reserved admin ID or name. Admin is enabled only while status reports the
admin secret `present`. The declaration is compared with the secret in constant
time. On the CLI it is declared with `--principal-env` only, never
`--principal`, and compared with the secrets file as read at that invocation;
MCP compares with what `recall serve` read at start.

## Caller refusals

`visibility config missing` (step 3), `caller identity missing` (step 4) and
`caller not recognized` (step 5) are the caller refusals. These rules hold for
them and for the step 1 config-problem refusal, except where a rule says
otherwise:

- **One text, two renderings.** MCP returns the text bare as a tool error (an
  `isError` result, no tool-name prefix). The CLI prints `recall: <text>` on
  stderr and exits 1:

  ```
  recall: visibility config missing
  recall: caller identity missing
  recall: caller not recognized
  ```

- **Fixed text only.** No results, no counts and no `request_id` line on either
  surface (contrast the availability refusals in
  [Query-refusal request id](query-results.md#query-refusal-request-id)). The
  declaration is never echoed, and the config-problem text never carries a
  value from the file.
- **A wrong secret is an unknown caller**: the same text, bytes and exit code as
  any unrecognized declaration, as if admin were disabled. No refusal mentions
  admin.
- **First.** The gate runs before cursor decode, the availability check and any
  embedder call, so it refuses even when the query path is down.
- **The query log.** While the query log is on, a fresh query refused by a
  caller refusal writes one refused `query_log` row with the refusal text as
  its reason and no `query_results` rows; the declaration is not stored. A
  refused continuation, fetch, annotate or membership read, a config-problem refusal,
  and any refusal with the log off write no row.
- **Not an invocation-log rejection**: no `invocation_log` row.
- **Open and disabled mode.** Without connectors there is no gate; in disabled
  mode only step 1 applies, and the flags and header are accepted and ignored.

Elsewhere in a connector deployment:

- **Status keeps working** for every caller
  ([Caller-scoped status](status-callers.md#caller-scoped-status)).
- **`recall serve` does not start** under a config problem
  ([`recall serve`](operator-commands.md#recall-serve)), so the MCP tools never
  return the config-problem text: they proceed for admin or an accepted
  caller, or return a caller refusal (`recall_annotate`: `admin caller required`
  for everyone but admin).
- **Poster reads are never refused**
  ([Poster availability and logging](posters.md#poster-availability-and-logging)).
- **Annotate needs admin** in either mode and under a config problem.
- **Topic calls have their own refusals** and never return the texts above
  ([Topics](topic-overview.md#errors)).

## Privacy and limits

What recall protects, and what it can and cannot know, on every surface.

### Poster records are not private

Poster existence, poster IDs, names, name history and the bot and gone flags
are not private: visibility protects only message content and conversation
membership, and Topics are private to their owner. Admin can read, modify and
delete any owner's Topics
([Removing values and deleting Topics](topic-writes.md#removing-values-and-deleting-topics)).
The membership reads answer only within the
caller's visible conversations
([Membership filtering](membership.md#membership-filtering)). The poster
operations ignore any caller declaration, so every caller, in open mode and in
a connector deployment, refused or admin, reads the same records. Anyone who
can reach recall can enumerate every poster and its name history, and find
posters by any name they have been seen under.

### Visibility is not a defence against a hostile bot

[Read scoping](#read-scoping) gives a bot that declares its own poster ID only
the conversations it is a member of. recall trusts the declaration it is given
and does not authenticate it, so a process that can choose its declaration, or
read the operator's config, can claim another poster's identity, read what
that poster sees, and read, write and delete that poster's Topics.

### Name lookup chains can skip or repeat a poster

A name lookup ranks names as they are when each page is served. If a poster
gains or changes a name mid-chain, its score can cross the page boundary, so
the rest of the chain may miss it or list it twice. A chain over unchanged
names delivers every candidate exactly once; the poster list never skips or
repeats. When names may have changed, start a fresh lookup.

### Name history limits

- **recall knows a past name only if it observed it in use.** A name adopted
  and dropped between two observations never appears in `names`.
- **Name times are recall's observation times.** `first_seen` is when recall
  first saw a name, not when the poster adopted it.

### Hits show the name recorded at ingest

A hit's [`posters`](query-results.md#posters-on-result-envelopes) show, in
`names_at_ingest`, the author name recorded when each message was ingested.
For a message ingested as it was posted, that is the name in use then; for a
backfilled message it is the name at backfill time, so an old message
backfilled after a rename shows the new name. `current_name` shows the name
now.

### Replies to old threads are not tracked

For a `kind: slack` instance, replies to threads older than `thread_horizon`
(30 days by default) are not tracked. The backfill fetches every thread's
replies once, whatever its age; after that, a new reply to a thread older than
the horizon is found only if it was also sent to the channel. Status shows the
horizon per instance.

### Edits and deletes older than the rescan window

For a `kind: slack` instance, a trailing rescan re-reads each
conversation's last `rescan_window` (7 days by default), messages and thread
replies, once per `rescan_period` (15 minutes by default): an edit replaces the
searchable text, and a message deleted at the source is deleted from recall.
When [cycles fit their interval](../architecture/ingester-slack.md#cycle-timing),
this normally takes the rescan period plus one `cycle_interval`, about
17 minutes at the defaults. Status shows both settings per instance.

The trailing rescan does not cover messages older than `rescan_window`.
Outside it there is no general edit/delete scan; incidental
[older-band re-delivery](../architecture/ingester-slack-history.md#older-band-fallback)
can still apply edits.

### Replies to threads older than D

D (`thread_reread_window`) is the per-cycle thread re-read window: each cycle
picks up new replies in threads whose parent lies inside the newest D. D is
never longer than the horizon and equals it by default. Under the
older band fallback
([ingester-slack-history.md, Older band fallback](../architecture/ingester-slack-history.md#older-band-fallback)) D is
shorter, and the rest of the horizon is re-read once per `rescan_period`.
When [cycles fit their interval](../architecture/ingester-slack.md#cycle-timing),
a reply to a thread older than D but inside the horizon is normally findable
within the rescan period plus one `cycle_interval`, about 17 minutes at the
defaults. Status shows D per instance.
