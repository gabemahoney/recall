# `connectors.yaml` and the JSONL format

A connector instance is a named source that `recall serve` reads on a fixed
cycle, and the only way recall ingests content. Two kinds exist: `jsonl`, one
file in recall's JSONL format v1, which any program can write, and `slack`,
the [Slack connector](setup.md#3-the-slack-connector). With no instance
configured, `recall serve` starts and ingests nothing, and `recall status`
reports the ingest path `not_operational` with `no ingest source configured`.
The engineer-facing rules are in the
[ingester architecture](../architecture/ingester.md#1f-the-jsonl-connector).

Configuring any instance makes the state directory a
[connector deployment](#a-connector-deployment-is-permanent) for good. The
eval suite's corpus loaders (`internal/ingest/testingester`) are not an
operator surface.

## Location

`connectors.yaml` sits at the root of the state directory, beside
`model_config.yaml`. With no file, no instance is configured. Under the
supervisor, the state directory is `serve.state_dir` in `supervisor.yaml`
(see [Supervised state directory](supervisor-operations.md#supervised-state-directory)).

## Minimal example

Write a JSONL file (format below), then declare instance `work` over it. The
`path` must be absolute:

```yaml
instances:
  - name: work
    kind: jsonl
    path: /srv/recall-sources/work.jsonl
```

Restart serve so it reads the file (see [The restart rule](#the-restart-rule)):

```
recall supervise restart serve
```

Serve logs one line per started instance:

```
recall serve: connector instance "work" (jsonl) started: cycle interval 2m0s
```

`recall status --state-dir <serve.state_dir>` then shows the instance. The
ingest path reads `not_operational` until the instance's first successful
cycle, which runs as serve starts. Then:

```
PATH    STATE        REASON
query   operational  -
ingest  operational  -
mode: enforced
admin secret: absent
CONNECTOR  STATE  LINE  LAST_SUCCESSFUL_CYCLE
work       ok     -     2026-10-05T20:25:00Z
```

`admin secret: absent` means no admin secret is written yet
([Secrets file states](secrets.md#secrets-file-states)); the fields are in
[`recall status`](../reference/status.md#connector-deployment-status).

## Cycle settings

Three optional top-level keys set every instance's cycle. Each is a Go
duration string, such as `90s`, `2m` or `1h30m`:

| Key | Default | Constraint |
|-----|---------|------------|
| `cycle_interval` | `2m` | At least `1s`, and less than the effective `membership_max_age` in `visibility.yaml` (`15m` when it is unset; see [read-path-visibility-modes.md, The cross-file rule](../architecture/read-path-visibility-modes.md#the-cross-file-rule)). Measured from the start of one cycle to the start of the next; a cycle that runs longer than the interval is followed at once by the next. |
| `backfill_budget` | Half the effective `cycle_interval` | Positive, and less than `cycle_interval`. |
| `poster_refresh_period` | `30m` | Positive. |

```yaml
cycle_interval: 1m
backfill_budget: 20s
poster_refresh_period: 30m
instances:
  - name: work
    kind: jsonl
    path: /srv/recall-sources/work.jsonl
```

Status reports the ingest path not operational when an enabled instance has
had no successful cycle within 5 minutes, so with a `cycle_interval` of 5
minutes or more, a healthy instance reads not operational between cycles.

## Instances

Each entry under `instances` takes:

| Key | Required | Notes |
|-----|----------|-------|
| `name` | Yes | 1 to 32 characters from lowercase `a`–`z`, `0`–`9`, `-` and `_`. Unique in the file. `slack` is reserved and refused. |
| `kind` | Yes | `jsonl` or `slack`. Any other kind is refused. |
| `enabled` | No | `true` or `false`. Default `true`. A disabled instance is not run and not shown in status, but it is still configured. |
| `path` | Yes, for `jsonl` | Absolute path of the JSONL file. A path that does not exist is accepted: the instance reports `source_unavailable` until the file appears. |
| `readers` | Yes, for `slack` | Nonempty, ordered list of secrets-file Reader Keys. Each holds a bot token ([Step 2](setup.md#step-2-install-the-app-and-store-the-token)). A key starts with an ASCII letter or `_`, followed by ASCII letters, digits or `_`, and is never `admin_secret`. Conversations follow [Reader membership](slack-connector.md#reader-membership). |
| `thread_horizon` | No, `slack` only | Go duration. Default `720h` (30 days). Thread replies are tracked only for parents newer than it ([Thread replies](slack-connector.md#thread-replies-the-horizon-and-d)). |
| `thread_reread_window` | No, `slack` only | Go duration, D. Default equal to the effective `thread_horizon`. Each cycle re-reads the newest D for new thread replies; with D shorter than the horizon, the rest of the horizon is re-read once per `rescan_period`. Never longer than `thread_horizon` ([How D is set](slack-connector.md#how-d-is-set)). |
| `rescan_window` | No, `slack` only | Go duration. Default `168h` (7 days). How far back the trailing rescan re-reads messages and thread replies for edits and deletes ([Freshness: the trailing rescan](slack-connector.md#freshness-the-trailing-rescan)). |
| `rescan_period` | No, `slack` only | Go duration. Default `15m`. How often each conversation is rescanned. |

Any other key, at the top level or in an entry, is refused, and so is a key
of one kind in an entry of the other, such as `rescan_window` on a `jsonl`
instance (`unknown_key`).

Use one Slack instance per workspace on an install, with its own Readers.
For another workspace on the same install, add another instance, as below.
A separate install can run its own instance of the same workspace using
its own Readers.

For an existing install, follow the [Reader bot cutover](setup.md#reader-bot-cutover).
Keep existing instance names and check the complete decided Reader list at
cutover. See [Cutover data and purge](setup.md#cutover-data-and-purge) for
retained versus purged data and the pre-completion Reader-removal warning.

Authentication supplies each Reader Identity and the workspace (Tenant).
The first successful workspace binding is recorded permanently for the
instance; changing Reader Keys does not change it. Tenant IDs are not YAML
settings, and the loader does not check them for uniqueness. See
[Reader states](availability.md#reader-states) for `tenant_mismatch` and
duplicate identities.

Two workspaces, with thread and rescan defaults written out for `work`:

```yaml
instances:
  - name: work
    kind: slack
    readers:
      - slack_work_reader_a
      - slack_work_reader_b
    thread_horizon: 720h
    thread_reread_window: 720h
    rescan_window: 168h
    rescan_period: 15m
  - name: home
    kind: slack
    readers:
      - slack_home_reader
```

Reader validation applies to disabled instances too:

| Problem | Code |
|---------|------|
| `readers` absent, null (including no value) or an empty list | `required_key_missing` |
| Not a list, or an entry that is not a string (except null below) | `wrong_type` |
| A null entry or a string that is not a valid secrets-file key | `malformed_reader_key` |
| An entry naming `admin_secret` | `reader_key_is_admin_key` |
| A key repeated within one instance | `duplicate_reader_key` |
| A key used by more than one instance, even when disabled | `reader_key_shared` |

These problems report a schema key such as `instances[0].readers[1]` and
its line, without values. Distinct keys holding the same bot identity pass
configuration validation; admin Reader status identifies the later copy as
[`duplicate`](availability.md#reader-states).

The old Slack keys `channels`, `token_key`, `dm_include`, `dm_bots_add` and
`dm_bots_only` are refused as `removed_key`, with the fixed guidance
`use readers: conversations follow the readers' membership`. Their values
are neither judged nor echoed. On a JSONL instance, those keys and
`readers` are all `unknown_key`; JSONL's format and defaults are unchanged.

Each duration key must be a positive Go duration: a value that does not
parse is refused (`malformed_duration`), as is zero or a negative value
(`non_positive_duration`), a key written with no value (`empty_value`) and a
list or map (`wrong_type`). `rescan_window` and `rescan_period` are not
bounded by any other key. A `thread_reread_window` longer than
`thread_horizon` is refused (`reread_window_over_horizon`). The full
[problem-code inventory](../reference/status.md#connector-deployment-status)
is in the status reference.

## Instance names are permanent

Once an instance has ingested anything, its name is permanent: the stored
items, posters and memberships carry it. To retire an instance, set
`enabled: false` and keep the entry:

```yaml
instances:
  - name: work
    kind: jsonl
    enabled: false
    path: /srv/recall-sources/work.jsonl
```

Removing or renaming the entry of an instance that holds data, or deleting
`connectors.yaml` while any instance holds data, makes the configuration
invalid.

## Invalid or missing file

An invalid `connectors.yaml`, or a missing one while the database holds
instance data, is a config problem:

- `recall serve` refuses to start. It prints one line on stderr and exits 1,
  before it writes anything:

  ```
  recall: connectors config "<state-dir>/connectors.yaml" invalid: reserved instance name (key instances[0].name, line 2)
  ```

  The line names the file, the kind of problem and, where they apply, the
  key and the line. Under the supervisor, serve is relaunched under the
  restart backoff until the file is fixed.
- `recall query`, `recall fetch`, `recall poster conversations` and
  `recall conversation members` fail with the same text after `recall: `,
  for every caller, admin included. `recall annotate` fails with it for
  admin and with `admin caller required` for every other caller.
- `recall status` keeps working, exits 0 and reports the problem with
  `mode: undetermined`; as admin it still shows every conversation.
- `recall poster list`, `recall poster get` and `recall poster lookup` keep
  working.

No value from the file is ever echoed. A name-permanence problem names the
instance that holds data and says what to do instead:

```
recall: connectors config "<state-dir>/connectors.yaml" invalid: no entry for an instance that holds instance data (instance "work"); set enabled: false on the instance instead of removing or renaming it
recall: connectors config "<state-dir>/connectors.yaml" invalid: file missing while the database holds instance data (instance "work"); restore the file, and set enabled: false on an instance instead of removing it
```

The surface reference lists the
[problem codes and status fields](../reference/status.md#connector-deployment-status).

## A connector deployment is permanent

The first writable invocation of `recall serve`, `recall query`, `recall fetch`,
`recall annotate`, `recall status`, `recall poster conversations` or
`recall conversation members` that reads a valid `connectors.yaml` declaring
an instance, enabled or not, durably marks the state directory as a
connector deployment. Read-only calls cannot set the mark; see the
[state-directory prerequisites](setup.md#1-state-directory). The mark is never
cleared
([read-path-visibility-modes.md](../architecture/read-path-visibility-modes.md)
covers the mark and the refusal order). In a connector deployment:

- message reads (query and fetch) and membership reads run for the declared
  caller under [`visibility.yaml`](visibility.md): admin
  ([Admin through the CLI](secrets.md#admin-through-the-cli)) sees
  everything, a bot only its own conversations, no declaration gets
  `caller identity missing` and any other `caller not recognized`; with
  `enforce: false` every caller sees everything;
- annotate runs only as admin (`admin caller required` for every other
  caller), with enforcement on or off;
- status keeps working and shows each caller only what it can see;
- poster reads return the same records to every caller
  ([Privacy and limits](../reference/connector-deployments.md#privacy-and-limits));
- Topic commands need an owner or admin caller
  (`accepted caller identity required`) and never set the mark themselves.

Removing `connectors.yaml` never returns the directory to open mode. With
instance data in the database, a missing file is the config problem above;
without it, reads stay gated exactly as above. Removing `visibility.yaml`
never opens anything either (see
[Invalid or deleted file](visibility.md#invalid-or-deleted-file)). The
refusal order and texts are in
[Connector deployments](../reference/connector-deployments.md).

## The restart rule

An edit to `connectors.yaml` or `visibility.yaml`, or the deletion of either,
reaches `recall serve` only after serve is restarted; one-shot CLI commands
apply it on their next invocation. Serve reads both files once, at start,
and nothing watches them. Under the supervisor, restart serve with
`recall supervise restart serve`.

## JSONL format v1

The file is UTF-8 JSON Lines: one JSON object per line, LF or CRLF line
endings. Blank lines are skipped but counted, so a line number is always the
physical line. There are no comments.

**Header.** The first non-blank line is the header, with exactly these three
fields:

```json
{"kind":"header","format":"recall-jsonl","version":1}
```

**Records.** Every later line is one record. Its `kind` is one of:

| `kind` | Required fields | Optional fields |
|--------|-----------------|-----------------|
| `poster` | `id` | `name`, `is_bot`, `gone` |
| `conversation` | `id`, `members` | `name`; `conversation_kind`, required on the conversation's first record |
| `message` | `conversation`, `id`, `author`, `ts`, `text` | `thread_root`, `mentions`, `author_name` |
| `edit` | `conversation`, `id`, `text` | — |
| `delete` | `conversation`, `id` | — |

- `conversation_kind` is `public_channel`, `private_channel`, `dm` or
  `group_dm`.
- `ts` is an RFC 3339 timestamp.
- A `poster` `id`, `author`, and the entries of `members` and `mentions` are
  native poster IDs, without the instance prefix: write `U0EXAMPLE01`, and
  recall adds `work:` to make the poster ID `work:U0EXAMPLE01`. A value
  already written as `work:U0EXAMPLE01` is stored as `work:work:U0EXAMPLE01`.
- `thread_root` is the `id` of the message a reply belongs to.
- A `message`, `edit` or `delete` names a conversation an earlier
  `conversation` record declared.
- IDs are non-empty, with no whitespace, control or invisible format
  characters. A field a kind does not list is refused.

```json
{"kind":"header","format":"recall-jsonl","version":1}
{"kind":"poster","id":"U0EXAMPLE01","name":"Example Poster"}
{"kind":"conversation","id":"C0EXAMPLE01","name":"example-channel","conversation_kind":"public_channel","members":["U0EXAMPLE01"]}
{"kind":"message","conversation":"C0EXAMPLE01","id":"M0EXAMPLE01","author":"U0EXAMPLE01","ts":"2026-10-05T12:00:00Z","text":"hello from the example channel"}
```

**Restated state.** `poster` and `conversation` records restate the present.
A later `poster` record changes only the fields it carries. A later
`conversation` record's `members` is the full current member set, replacing
the previous one: list everyone, every time.

**Append to update.** Add new records to the end of the file: new messages,
`edit` records carrying a message's new text, `delete` records, and restated
posters and conversations. Write each record as a complete line ending in a
newline; a final line without its newline is read once it holds a complete
JSON object. Each cycle reads what was appended since the last one.

**The `:` rule.** Conversation IDs and message IDs never contain `:` (the
`id` of a `conversation`, `message`, `edit` or `delete`, the `conversation`
field, and `thread_root`). A stored item's external ID is
`<conversation-id>:<message-id>`, so a `:` in either part could make two
messages share one external ID. (This is not the numeric item ID
`recall annotate` takes.) Poster native IDs (a `poster` `id`, `author`,
`members`, `mentions`) may contain `:`.

**When status shows `malformed_source`.** Status shows the instance's state
as `malformed_source` and the 1-based line of the bad record in the `LINE`
column (`line` in JSON):

```
CONNECTOR  STATE             LINE  LAST_SUCCESSFUL_CYCLE
work       malformed_source  8     2026-10-05T20:25:01Z
```

Everything before that line was ingested, and every cycle stops there until
you correct the record in place. The next cycle resumes from that line,
ingesting nothing twice, and the state returns to `ok`. After 5 minutes
without a successful cycle the ingest path also reads not operational.
