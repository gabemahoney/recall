# Status by caller

What [`recall status`](status.md#recall-status) and
[`recall_status`](status.md#recall_status) show each caller in a
[connector deployment](connector-deployments.md) and under a config problem.

## Caller-scoped status

The [declared caller](surfaces.md#caller-declaration) (the `--principal` or
`--principal-env` flag on the CLI, the `X-Recall-Principal` header on MCP)
decides what status adds. Every caller sees the service-level health: the path
states and reasons, any `query_modes_served` and `semantic_search`, whether an
upgrade or an eligible [Catch-Up](status.md#catch-up) is in progress, the
[supervisor block](surfaces.md#supervisor-block),
and the elements of [Connector deployment status](status.md#connector-deployment-status).
The [semantic-off block](status.md#semantic-search-off) is shared with admin,
accepted, refused and undeclared callers, including in open mode and under a
config problem.

Only admin and open mode receive Catch-Up's `done` and `total`; a valid admin
retains them under a config problem. Every non-admin connector caller gets
the flag alone, including disabled-mode, refused, undeclared and config-problem
callers. Status then adds:

| Caller | Caller block (`caller.state`) | Conversation rows | Topic block | Admin-only fields |
|--------|-------------------------------|-------------------|-------------|-------------------|
| Declares nothing | `missing` | None | None | Withheld |
| Declares anything that is not admin or an accepted caller | `not_recognized` | None | None | Withheld |
| An [accepted caller](connector-deployments.md#the-access-gate) | `accepted`, with its poster ID, current name and visible-conversation count | One per conversation it can see | Its own figures (owner shape), except under a config problem | Withheld |
| [Admin](connector-deployments.md#admin) | `admin` | Every row, also under a config problem | Totals across every owner (admin shape), also under a config problem | Shown: `lag`, the [upgrade counts](../operator/availability.md#upgrade-counts-are-admin-only), [Catch-Up counts](status.md#catch-up), each connector instance's [`credentials` array and `tenant_id`](status.md#connector-deployment-status), [`cutover_purge`](status.md#cutover-purge) and `dm_list_warning.poster_ids` |

Every audience receives `credential_count` and `credentials_failing` for an
instance with configured Credentials, including zero failures; both are absent
for an instance without Credentials. For a generic reporting connector with
three Credentials and one failure, accepted, refused and undeclared callers
receive this fragment, including in disabled mode:

```json
"credential_count": 3,
"credentials_failing": 1
```

Only admin receives `credentials` and its nested names, states, poster identities,
duplicate/scope notes and request counts. Every non-admin view omits the entire
array, `tenant_id` and the whole `cutover_purge` block, with no Tenant/purge
table, including accepted, refused and undeclared callers and disabled mode.
Field and presence rules are in the
[status reference](status.md#connector-deployment-status).

- **Refused or undeclared callers see service-level health only**, with no
  Topic block, except an accepted Topic owner in a deployment without
  `visibility.yaml` ([Topic block](#topic-block)). A declaration reads
  `not_recognized` when it is not an accepted caller (step 5 of
  [the access gate](connector-deployments.md#the-access-gate)), when
  `visibility.yaml` is missing, and under a config problem. A wrong admin
  secret reads exactly like an unknown poster ID; status names no cause.
- **Disabled mode** (`enforce: false`): every non-admin caller, declared or
  not, sees every row, with an accepted caller's columns. Its caller block
  reports what its declaration would be with enforcement on: `missing`,
  `not_recognized`, or `accepted` with the number of rows shown. Admin-only
  fields remain withheld, including the whole purge block and its table.
- **Open mode:** no connector or caller block, no row and no Topic block;
  upgrade and Catch-Up counts are shown.
- **Status always answers**, exit 0, for every caller.

The CLI prints the caller block after the connector tables and before the
supervisor block: `caller: <state>`, for an accepted caller followed by
`, poster <poster-id>, name <name>, visible conversations <n>` (`-` for no
current name), then `caller warning: <warning>` when there is one. The
conversation table follows, with `-` for an absent value, RFC 3339 times and
ages in whole seconds (`120s`); `LAST_SNAPSHOT` is the last successful
snapshot, and the `LAG` column appears only for admin. A Topic block's line
comes after the rows.

Accepted caller `work:U0EXAMPLE01`, a member of three conversations in a JSONL
instance, one still backfilling, and owner of two Topics; after the connector
table:

```
caller: accepted, poster work:U0EXAMPLE01, name Example Bot, visible conversations 3
CONVERSATION      NAME             KIND             SNAPSHOT  SNAPSHOT_ERROR  COMPLETE  LAST_SNAPSHOT         SNAPSHOT_AGE  BACKFILL     LAST_SYNC             ERROR  FETCHED  STORED
work:C0EXAMPLE01  example-channel  public_channel   ok        -               true      2026-10-05T11:58:00Z  120s          complete     2026-10-05T11:59:30Z  -      120      120
work:C0EXAMPLE02  example-private  private_channel  ok        -               true      2026-10-05T11:58:00Z  120s          in_progress  -                     -      0        0
work:C0EXAMPLE03  -                dm               ok        -               true      2026-10-05T11:58:00Z  120s          complete     2026-10-05T11:59:30Z  -      14       14
topics: 2 Topics, 5 values, 321 bytes; not yet searchable 5; awaiting re-embedding 0
```

The same status in JSON:

```json
{
  "query": {
    "state": "operational"
  },
  "ingest": {
    "state": "operational"
  },
  "mode": "enforced",
  "admin_secret": {
    "state": "present"
  },
  "connectors": [
    {
      "name": "work",
      "state": "backfilling",
      "last_successful_cycle_at": "2026-10-05T11:59:30Z"
    }
  ],
  "caller": {
    "state": "accepted",
    "poster_id": "work:U0EXAMPLE01",
    "name": "Example Bot",
    "visible_conversations": 3
  },
  "conversations": [
    {
      "ref": "work:C0EXAMPLE01",
      "name": "example-channel",
      "kind": "public_channel",
      "snapshot": {
        "result": "ok",
        "error_class": null,
        "last_attempt_at": "2026-10-05T11:58:00Z",
        "last_successful_at": "2026-10-05T11:58:00Z",
        "complete": true,
        "age_seconds": 120
      },
      "backfill": "complete",
      "last_sync_at": "2026-10-05T11:59:30Z",
      "error_class": null,
      "fetched_count": 120,
      "stored_count": 120
    },
    {
      "ref": "work:C0EXAMPLE02",
      "name": "example-private",
      "kind": "private_channel",
      "snapshot": {
        "result": "ok",
        "error_class": null,
        "last_attempt_at": "2026-10-05T11:58:00Z",
        "last_successful_at": "2026-10-05T11:58:00Z",
        "complete": true,
        "age_seconds": 120
      },
      "backfill": "in_progress",
      "last_sync_at": null,
      "error_class": null,
      "fetched_count": 0,
      "stored_count": 0
    },
    {
      "ref": "work:C0EXAMPLE03",
      "name": null,
      "kind": "dm",
      "snapshot": {
        "result": "ok",
        "error_class": null,
        "last_attempt_at": "2026-10-05T11:58:00Z",
        "last_successful_at": "2026-10-05T11:58:00Z",
        "complete": true,
        "age_seconds": 120
      },
      "backfill": "complete",
      "last_sync_at": "2026-10-05T11:59:30Z",
      "error_class": null,
      "fetched_count": 14,
      "stored_count": 14
    }
  ],
  "topics": {
    "topics_used": 2,
    "values_used": 5,
    "bytes_used": 321,
    "not_yet_searchable": 5,
    "awaiting_reembed": 0
  }
}
```

An accepted caller that can see no conversation gets no rows and a warning:

```
caller: accepted, poster work:U0EXAMPLE04, name -, visible conversations 0
caller warning: this caller sees no conversation
```

```json
"caller": {
  "state": "accepted",
  "poster_id": "work:U0EXAMPLE04",
  "name": null,
  "visible_conversations": 0,
  "warning": "this caller sees no conversation"
}
```

Admin's view of the same deployment has `"caller": {"state": "admin"}`, a row
for every included conversation, each ending in `lag` (`"lag": 95` on
`work:C0EXAMPLE01`, `"lag": null` on the empty `work:C0EXAMPLE02`), and the
admin Topic block, `"topics": {"pending": 12, "failed": 0, "awaiting_reembed": 0}`,
printed after the rows as:

```
topics: pending 12, failed 0, awaiting re-embedding 0
```

| Field | Meaning |
|-------|---------|
| `caller` | Present in a connector deployment and under a config problem. |
| `caller.state` | `missing`, `not_recognized`, `accepted` or `admin`. |
| `caller.poster_id` | Accepted callers only: the poster ID from recall's poster record, never the declared value. |
| `caller.name` | Accepted callers only: the poster's current name; `null` when it has none. |
| `caller.visible_conversations` | Accepted callers only: the number of rows shown. |
| `caller.warning` | Accepted callers with no row only: `this caller sees no conversation`. |
| `conversations` | The rows the caller may see, sorted bytewise by `ref`. Absent when there are none. |
| `conversations[].ref` | The conversation reference, `<instance>:<native-conversation-id>`. |
| `conversations[].name` | Its current name; `null` when unknown. |
| `conversations[].kind` | `public_channel`, `private_channel`, `dm` or `group_dm`. |
| `conversations[].snapshot.result` | The last membership snapshot attempt: `never` (none made), `ok` or `failed`. |
| `conversations[].snapshot.error_class` | A failed attempt's error class; `null` otherwise. |
| `conversations[].snapshot.last_attempt_at` | The last attempt's time; `null` when none was made. |
| `conversations[].snapshot.last_successful_at`, `.complete`, `.age_seconds` | The last successful snapshot's time, whether it was complete, and seconds since it; each `null` when none succeeded. |
| `conversations[].backfill` | `in_progress` (including before the first sync) or `complete`. |
| `conversations[].last_sync_at` | The last successful sync; `null` when it never synced. |
| `conversations[].error_class` | The error class of the last failed sync; `null` when its last sync step did not fail. |
| `conversations[].fetched_count` | Distinct messages fetched from the source and not since seen deleted. |
| `conversations[].stored_count` | Items stored for it. Once backfill is complete it equals `fetched_count` unless something was lost. |
| `conversations[].lag` | Admin only: seconds from its newest stored item's timestamp to the status call, never capped; `null` when nothing is stored. |
| `topics` | The [Topic block](#topic-block). Absent in open mode, for every caller the Topic classification refuses, and when its read fails. |

- **Rows** exist only for conversations a connector instance currently
  includes. A grant for a conversation not included adds no row and no count.
- **Every key but `lag` is on every row**, `null` when unknown or absent.
  Times are UTC, to the second.
- **The same rows on both surfaces**, read from durable state serve writes, on
  every call, also while serve is down. `recall_status` resolves the caller
  against serve's start-time `visibility.yaml` and admin secret, the CLI
  against the files at that invocation.

## Topic block

The `topics` block follows the Topic classification of the declaration
([Owners](topic-overview.md#owners)), not the caller block:

- **An accepted Topic owner** sees its own figures only; a bot never sees
  another bot's figure, or any total.
- **Admin** sees totals across every owner, in a connector deployment and under
  a config problem, from which no single owner's figure can be told.
- **No block** for open mode, an undeclared caller, and a declaration the
  classification refuses (a wrong admin secret, an unknown poster ID, any
  non-admin under a config problem). Open-mode status is byte-identical to a
  status without Topics.
- **Without `visibility.yaml`** the message gate refuses every caller but
  admin, so an owner's `caller.state` reads `not_recognized`, yet Topic calls
  accept it and its block is present beside the caller block.
- **Disabled mode** (`enforce: false`) changes nothing: an accepted owner and
  admin get a block, every other caller none.

The owner block:

| Key | Meaning |
|-----|---------|
| `topics_used`, `values_used`, `bytes_used` | The caller's usage, as [`recall topic usage`](topic-reads.md#recall-topic-usage) reports it, without the limits. |
| `not_yet_searchable` | The caller's live values with no recorded vector from the current Topic model (the incoming model during a message upgrade), failed or not. |
| `awaiting_reembed` | The caller's live, nonfailed values with a current-model embedding made before a Topic key change, awaiting a new one. |

Admin's block:

| Key | Meaning |
|-----|---------|
| `pending` | Live values, across every owner, with no recorded current-model vector, not failed and outside the upgrade backlog. |
| `failed` | Values, across every owner, in the failed state. |
| `awaiting_reembed` | The sum of every owner's `awaiting_reembed`. |
| `reembed_phase` | During the [Topic re-embed phase](../operator/upgrade-and-availability.md#during-the-topic-re-embed-phase), with a current Topic model recorded. Absent during the message upgrade, outside the phase and for every owner. |
| `reembed_phase.re_embedded` | Live, nonfailed upgrade-backlog values with a recorded current-model vector. |
| `reembed_phase.awaiting` | Live, nonfailed upgrade-backlog values without one. |

- **The states exclude each other.** A value is in at most one of `pending`,
  `failed` and `awaiting_reembed`, and an owner's `not_yet_searchable` and
  `awaiting_reembed` never share a value. Each figure is counted from value
  rows. A re-embedding that keeps failing
  counts only in `failed` and keeps its previous vector.
- **Phase progress partitions the backlog.** Every live backlog value counts
  once in `re_embedded`, `awaiting` or `failed`, failure first even with a
  current-model vector, and never in `pending`. A nonfailed backlog value whose
  current-model vector predates a key change counts in both `re_embedded` and
  `awaiting_reembed`.
- **Background progress.** With a resolved embedder, serve drains new, pending
  and key-change values; failed values retry after a durable backoff. A failed
  value with a current-model vector stays searchable and is not counted in
  `not_yet_searchable` (see
  [How Topics share the embedder](../operator/topics-config.md#how-topics-share-the-embedder)).
- **Only live values count**: not a staged value before its write publishes,
  a removed value not yet purged, or a collapsed value. Figures move when a
  write publishes.
- **No limit and no name.** No figure is a key, alias, value or limit, and
  status never reads `topics.yaml`; the limits are in
  [`topics.yaml`](../operator/topics-config.md) and
  [`recall topic usage`](topic-reads.md#recall-topic-usage).
- **Omitted, never partial,** when the Topic read fails, panics or misses the
  probe timeout; everything else is unaffected
  ([Status is always responsive](../operator/availability.md#status-is-always-responsive)).

Availability and search during an upgrade are in
[Topics during a model upgrade](../operator/upgrade-and-availability.md#topics-during-a-model-upgrade).

The CLI line, after the conversation rows and before the supervisor block, in
plain decimals: an owner's
`topics: <n> Topics, <n> values, <n> bytes; not yet searchable <n>; awaiting re-embedding <n>`,
admin's `topics: pending <n>, failed <n>, awaiting re-embedding <n>`. When
admin's block has `reembed_phase`,
`topic re-embed phase: re-embedded <n>, awaiting <n>` follows directly, both
figures printed even when zero. For owner `work:U0EXAMPLE01` without
`visibility.yaml`:

```
caller: not_recognized
topics: 2 Topics, 5 values, 321 bytes; not yet searchable 5; awaiting re-embedding 0
```

For admin during the Topic re-embed phase, with illustrative counts:

```
topics: pending 2, failed 1, awaiting re-embedding 0
topic re-embed phase: re-embedded 3, awaiting 4
```

```json
"topics": {
  "pending": 2,
  "failed": 1,
  "awaiting_reembed": 0,
  "reembed_phase": {
    "re_embedded": 3,
    "awaiting": 4
  }
}
```
