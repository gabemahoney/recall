# Status

[`recall status`](#recall-status) and [`recall_status`](#recall_status). What
each caller sees in a connector deployment is in
[Caller-scoped status](status-callers.md#caller-scoped-status) and
[Topic block](status-callers.md#topic-block); the supervisor's part is in
[Supervisor block](surfaces.md#supervisor-block).

## `recall status`

```
recall status [--json] [--state-dir <path>]
              [--principal <id> | --principal-env <VAR>]
```

Report availability of the query and ingest paths. It exits 0 whatever the
paths' states: a down path is data, not an error. Status never refuses on caller
identity or configuration: it keeps working in a
[connector deployment](connector-deployments.md) and under a
config problem, and reports both
([Connector deployment status](#connector-deployment-status)). There, what it
shows also depends on the [declared caller](surfaces.md#caller-declaration);
in open mode the declaration is ignored.

Local state-access errors can still fail the command; read-only access requires
the [state-directory prerequisites](../operator/setup.md#1-state-directory).

| Flag | Notes |
|------|-------|
| `--json` | Emit the `availability.Status` struct as JSON. |
| `--principal <id>`, `--principal-env <VAR>` | Global flags: the caller whose view status shows in a connector deployment or under a config problem. Ignored in open mode. |

Table mode, in open mode with semantic search on and no upgrade or Catch-Up shown:

```
PATH    STATE            REASON
query   operational      -
ingest  not_operational  no ingest source configured
```

During an upgrade both paths read `not_operational` with the upgrade reason,
and an upgrade line follows the path table:

```
PATH    STATE            REASON
query   not_operational  upgrade in progress: re-embedded 42 of 1000
ingest  not_operational  upgrade in progress: re-embedded 42 of 1000
upgrade: re-embedded 42 of 1000
```

The counts reach only admin and open mode; every other caller in a connector
deployment or under a config problem sees `upgrade: in progress` and the bare
reason `upgrade in progress`, in status and in query refusals (see
[Upgrade counts are admin-only](../operator/availability.md#upgrade-counts-are-admin-only)).
The line also reads `upgrade: in progress` while the total is still 0.

In a connector deployment with semantic search on, an embedder-only outage
(database available, no upgrade) makes the query path `not_operational` with
`embedding backend unavailable`. Every caller gets one more line after the
path table, before any upgrade line:

```
query modes served: browse, lexical
```

While on, it is absent otherwise, including in open mode
([Connector deployments: degraded query modes](../operator/availability.md#connector-deployments-degraded-query-modes)).

JSON during an upgrade, with semantic search on:

```json
{
  "query":  {"state": "not_operational", "reason": "upgrade in progress: re-embedded 42 of 1000"},
  "ingest": {"state": "not_operational", "reason": "upgrade in progress: re-embedded 42 of 1000"},
  "upgrade": {"in_progress": true, "done": 42, "total": 1000}
}
```

`upgrade` is omitted when no upgrade is in progress, and carries `in_progress`
alone for a caller the counts are withheld from. `query_modes_served`, after
`ingest`, is the served-modes line as an array, `["browse", "lexical"]`, under
the same condition (see
[JSON shape](../operator/availability.md#json-shape)).

When no connector instance is configured (open mode, or a `connectors.yaml`
listing none), or a recall config file is invalid, the ingest path reports
`not_operational` with `no ingest source configured`. An upgrade, database,
embedder or chunker reason (the latter two only while on) comes before it;
a deployment with at least one instance configured, enabled or not, never
reports it
([Reason strings](../operator/availability.md#reason-strings)).

### Semantic search off

With `semantic_search: off`, CLI and MCP status add
`"semantic_search": {"state": "off", "reason": "<off reason>"}` immediately
after the `query_modes_served` position in JSON. Every caller sees it in
every deployment, including open mode, refused or undeclared callers and
config-problem status. It remains present during database and upgrade
failures. The exact reason and a complete off example are in
[Availability semantics](../operator/availability.md#json-shape).

An operational off query path also emits
`"query_modes_served": ["browse", "lexical"]`. After the path table, before
any upgrade or later block, the CLI prints these two lines:

```text
query modes served: browse, lexical
semantic search is off: no embedder is configured; browse and lexical are served; to turn it on, install an embedder and set semantic_search: on in model_config.yaml
```

When database or upgrade failure leaves no modes served, the served-modes
element and line are omitted. The off block still follows `ingest` in JSON,
and its table line still follows the path table, before any later block.
With the switch on or absent, the off block and line are omitted.

The [supervisor block](surfaces.md#supervisor-block) shows both sidecars
`off` when the supervisor started with the switch off. It reflects that
supervisor's recorded choice, independently of the top-level
`semantic_search` element.

### Catch-Up

Both `recall status` and `recall_status` show Catch-Up only when the stored
episode is active, remaining work is positive, semantic search is on, the
database is available, no upgrade is in progress and the embedder probe is
healthy. Chunker or connector outages alone do not suppress it. Catch-Up
changes neither path's state nor reason; an embedder outage keeps the usual
outage reason and omits progress.

The [caller rule](status-callers.md#caller-scoped-status) determines the form:

| Counts | JSON fragment | CLI table line |
|--------|---------------|----------------|
| Shown | `"catch_up": {"in_progress": true, "done": <done>, "total": <total>}` | `catch-up: <done> of <total>` |
| Withheld | `"catch_up": {"in_progress": true}` | `catch-up: in progress` |

`done` is `total - remaining`, clamped to `0..total`. Both counts are present
even when zero for callers entitled to them.

In JSON, `catch_up` follows the `semantic_search` position, where `upgrade`
would be, before supervisor and deployment fields. Its table line occupies
the upgrade-line position, before later deployment and supervisor blocks.
Displayed Catch-Up and the semantic-off block never coexist.

Status reads the stored record and both remaining counts from one read-only
snapshot, without writing, migrating or ending an episode. A missing record
table or row, a read failure, timeout or recovered panic omits only Catch-Up;
absence alone does not prove completion. For capped units and episode
accounting, including the cancelled-upgrade limit, see
[Semantic Catch-Up](../architecture/semantic-search.md#semantic-catch-up).

### Connector deployment status

In a connector deployment, or under a config problem (an invalid
`connectors.yaml` or `visibility.yaml`, a missing `connectors.yaml` while the
database holds instance data, or a pair breaking the cross-file rule), status
adds up to five service-level elements. In open mode none appears. Every caller
sees the same health and aggregate Credential counts. Only admin sees Credential
details, which can identify a poster, the bound Tenant ID, Cutover Purge status,
and the poster IDs behind a DM-list warning. No field carries a secret or
conversation identity.
Status carries the disabled-mode warning in its output, never on stderr.

| Element | When | Table line |
|---------|------|------------|
| **Mode**: `enforced` or `disabled`; `undetermined` under a config problem | Always, outside open mode | `mode: <mode>`, after the path rows and any progress line |
| **Mode warnings**: the fixed [disabled-mode warning](connector-deployments.md#disabled-mode) | Disabled mode only | `mode warning: <warning>`, after the mode line |
| **Config problem**: the file, the problem and where it is, never a value from the file | Under a config problem, and without `visibility.yaml` (code `visibility_config_missing`; the mode stays `enforced`) | `config problem: <message>`, after the mode and warning lines |
| **Admin secret**: `absent`, `rejected`, `insecure` or `present`; admin is enabled only in `present`. Never the secret or anything derived from it. What each state means is in [Secrets file states](../operator/secrets.md#secrets-file-states) | Every connector deployment and, on the CLI, under a config problem | `admin secret: <state>`, after the mode and config-problem lines |
| **Connector health**: one entry per enabled instance, sorted by name (fields below) | A connector deployment with an enabled instance whose health could be read; omitted under a config problem | A `CONNECTOR` table before the supervisor block (`-` for an absent value), followed for admin by the Reader, request, Tenant/purge and DM-list tables when applicable |

In a connector deployment the ingest path is also `not_operational` when an
enabled instance is in `auth` error, has had no successful cycle within 5
minutes, or its health cannot be read. A recent successful cycle keeps ingest
operational under `degraded`, `backfilling`, `rate_limited` or
`conversation_unavailable`. `degraded` means some Credentials are Failing while
usable ones continue: the cycle succeeds and records no detail. Total Credential
failure remains an instance-wide failure. The texts are in
[Reason strings](../operator/availability.md#reason-strings).

Instance `work` stopped at a malformed line 8 for more than 5 minutes, for a
caller that declares nothing:

```
PATH    STATE            REASON
query   operational      -
ingest  not_operational  connector instance "work": no successful cycle within 5 minutes (state malformed_source)
mode: enforced
admin secret: present
CONNECTOR  STATE             LINE  LAST_SUCCESSFUL_CYCLE
work       malformed_source  8     2026-10-05T20:25:01Z
caller: missing
```

```json
{
  "query": {
    "state": "operational"
  },
  "ingest": {
    "state": "not_operational",
    "reason": "connector instance \"work\": no successful cycle within 5 minutes (state malformed_source)"
  },
  "mode": "enforced",
  "admin_secret": {
    "state": "present"
  },
  "connectors": [
    {
      "name": "work",
      "state": "malformed_source",
      "line": 8,
      "last_successful_cycle_at": "2026-10-05T20:25:01Z"
    }
  ],
  "caller": {
    "state": "missing"
  }
}
```

A `kind: slack` instance with a 30-day horizon, a 7-day re-read window and the
default rescan settings (7 days every 15 minutes), rate limited after a recent
successful cycle. `THREAD_HORIZON`, `REREAD_WINDOW` and `RATE_LIMITED` appear
whenever an instance has thread windows or is rate limited; `RESCAN_WINDOW` and
`RESCAN_PERIOD` whenever one has a rescan window or period. `CREDENTIALS` and
`FAILING` appear at the end when any instance has Credentials; counts include
literal `0`, and an instance without Credentials shows `-`. Here `home` is
JSONL; a table of JSONL instances only keeps the first four columns:

```
CONNECTOR  STATE         LINE  LAST_SUCCESSFUL_CYCLE  THREAD_HORIZON  REREAD_WINDOW  RESCAN_WINDOW  RESCAN_PERIOD  RATE_LIMITED  CREDENTIALS  FAILING
home       ok            -     2026-10-05T11:59:30Z   -               -              -              -              false         -            -
work       rate_limited  -     2026-10-05T11:59:30Z   720h0m0s        168h0m0s       168h0m0s       15m0s          true          1            0
```

```json
{
  "name": "work",
  "state": "rate_limited",
  "last_successful_cycle_at": "2026-10-05T11:59:30Z",
  "rate_limited": true,
  "thread_horizon": "720h0m0s",
  "thread_reread_window": "168h0m0s",
  "rescan_window": "168h0m0s",
  "rescan_period": "15m0s",
  "credential_count": 1,
  "credentials_failing": 0
}
```

Admin's view adds a Reader table immediately after connector health, then the
request table with one row per instance, Credential and method. Both precede
the caller line. Reader rows follow configuration order; `STATE`, `POSTER` and
`NOTE` use `-` when unknown. `NOTE` is the duplicated key for `duplicate` or
the needed scope for `missing_scope`.

This Slack instance uses `readers: [slack_work_token]`. Its Reader reports
state, poster identity and request counts:

```
CONNECTOR  KEY               STATE         POSTER           NOTE
work       slack_work_token  rate_limited  work:U0EXAMPLE01  -
CONNECTOR  KEY               METHOD                 REQUESTS_LAST_60_MINUTES  BUSIEST_MINUTE
work       slack_work_token  conversations.history  64                        6
work       slack_work_token  conversations.members  60                        2
work       slack_work_token  conversations.replies  18                        7
work       slack_work_token  users.conversations    60                        2
work       slack_work_token  users.info             9                         4
```

```json
"credentials": [
  {
    "key": "slack_work_token",
    "state": "rate_limited",
    "poster_id": "work:U0EXAMPLE01",
    "request_counts": [
      {"method": "conversations.history", "last_60_minutes": 64, "busiest_minute": 6},
      {"method": "conversations.members", "last_60_minutes": 60, "busiest_minute": 2},
      {"method": "conversations.replies", "last_60_minutes": 18, "busiest_minute": 7},
      {"method": "users.conversations", "last_60_minutes": 60, "busiest_minute": 2},
      {"method": "users.info", "last_60_minutes": 9, "busiest_minute": 4}
    ]
  }
]
```

An empty `request_counts` array contributes no request-table row; if all are
empty, that table is omitted. The Reader row remains.

A Slack instance with `readers: [reader_z, reader_a, reader_b]`, a bound
Tenant and one Failing Reader can report this admin fragment:

```json
"name": "work",
"state": "degraded",
"tenant_id": "T0EXAMPLE01",
"credential_count": 3,
"credentials_failing": 1,
"credentials": [
  {"key": "reader_z", "state": "ok", "poster_id": "work:U0EXAMPLE01", "request_counts": []},
  {"key": "reader_a", "state": "duplicate", "poster_id": "work:U0EXAMPLE01", "duplicate_of": "reader_z", "request_counts": []},
  {"key": "reader_b", "state": "missing_scope", "needed_scope": "channels:history,groups:history", "request_counts": []}
]
```

The generic list-exclusion warning remains available; Slack Readers do not
produce it. If an instance reports two excluded bots (`work:U0EXAMPLE04` and
`work:U0EXAMPLE05`), every caller's table gains a bot-count column before the
Credential counts (`-` for an instance without a warning). Every caller's
entry also carries `"dm_list_warning": {"bot_count": 2}`:

```
CONNECTOR  STATE  LINE  LAST_SUCCESSFUL_CYCLE  THREAD_HORIZON  REREAD_WINDOW  RESCAN_WINDOW  RESCAN_PERIOD  RATE_LIMITED  DM_LIST_WARNING_BOTS  CREDENTIALS  FAILING
work       ok     -     2026-10-05T11:59:30Z   720h0m0s        168h0m0s       168h0m0s       15m0s          false         2                     1            0
```

Admin's view adds, after any Tenant/purge table, one row per instance and excluded
bot, and admin's entry carries the IDs:

```
CONNECTOR  DM_LIST_EXCLUDED_POSTER
work       work:U0EXAMPLE04
work       work:U0EXAMPLE05
```

```json
"dm_list_warning": {
  "bot_count": 2,
  "poster_ids": ["work:U0EXAMPLE04", "work:U0EXAMPLE05"]
}
```

In disabled mode, without `visibility.yaml`, and under a config problem (here
an instance named `slack`, which is reserved), the table adds respectively:

```
mode: disabled
mode warning: visibility enforcement is disabled (enforce: false in visibility.yaml): every caller sees everything
admin secret: present
```

```
mode: enforced
config problem: visibility config missing
admin secret: present
```

```
mode: undetermined
config problem: connectors config "<state-dir>/connectors.yaml" invalid: reserved instance name (key instances[0].name, line 2)
admin secret: present
```

In disabled mode the JSON carries `"mode": "disabled"` and
`"mode_warnings": ["visibility enforcement is disabled (enforce: false in visibility.yaml): every caller sees everything"]`.
The config-problem JSON:

```json
"mode": "undetermined",
"config_problem": {
  "file": "<state-dir>/connectors.yaml",
  "problem": "reserved_name",
  "key": "instances[0].name",
  "line": 2,
  "message": "connectors config \"<state-dir>/connectors.yaml\" invalid: reserved instance name (key instances[0].name, line 2)"
},
"admin_secret": {
  "state": "present"
}
```

| Field | Meaning |
|-------|---------|
| `mode` | `enforced`, `disabled` or `undetermined`. Absent in open mode. `recall_status` reports the deployment `recall serve` resolved at start, so only the CLI reports `undetermined`, and only the CLI reports a `visibility.yaml` deleted while serve runs. |
| `mode_warnings` | Disabled mode only: a list holding the fixed disabled-mode warning. |
| `config_problem` | Under a config problem, and in a connector deployment without `visibility.yaml`. |
| `config_problem.file` | `connectors.yaml` or `visibility.yaml`; `connectors.yaml` for the cross-file rule. |
| `config_problem.problem` | The problem's stable code (table below). |
| `config_problem.key` | The schema key, such as `cycle_interval`, `instances[0].name` (0-based entry index), `instances[0]` for an unknown key inside an entry, or a root key of `visibility.yaml` such as `grants`. Absent when none applies. |
| `config_problem.line` | 1-based line in the file. Absent when none applies or is known (for the cross-file rule, when `cycle_interval` is unset). |
| `config_problem.instance` | Name-permanence problems only: the instance that holds data but has no entry, named from the database, not the file. |
| `config_problem.pair_file`, `pair_key`, `pair_line` | Cross-file rule only: the path of `visibility.yaml`, `membership_max_age`, and its 1-based line (absent when the key is unset). |
| `config_problem.message` | The one-line problem text: the same text serve's startup refusal and the query, fetch and membership-read refusals show (`visibility config missing` for that condition); an annotate shows a config-file problem's text to admin only. |
| `admin_secret.state` | `absent`, `rejected`, `insecure` or `present`. Present in a connector deployment and under a config problem. The CLI reads the secrets file on every invocation; `recall_status` reports what serve read at start. |
| `connectors` | Followed only by `caller`, `conversations` and `topics` ([Caller-scoped status](status-callers.md#caller-scoped-status)). |
| `connectors[].name` | The instance name. |
| `connectors[].tenant_id` | Admin only: the recorded native Tenant ID of a bound enabled instance, independent of Credentials or recorded health. Absent for unbound instances and every non-admin caller, including disabled mode. JSONL does not bind a Tenant. |
| `connectors[].cutover_purge` | Admin only: applicable Slack instances' [Cutover Purge status](#cutover-purge), including before health or Tenant exists. JSONL and every non-admin caller omit it. |
| `connectors[].state` | `ok`, `degraded`, `backfilling`, or an error class: `auth`, `rate_limited`, `conversation_unavailable`, `source_unavailable`, `malformed_source` or `internal`. Absent until health is first recorded (a completed cycle, a rate limit, or a recovered factory or loop panic). Precedence: instance-wide failure, `degraded`, `backfilling`, cycle condition, `rate_limited`, `ok`. `degraded` is a successful cycle with partial Credential failure and no detail; connectors without Credential reports never gain it. `conversation_unavailable` is a successful cycle condition: other conversations are still read. A recovered panic records `internal` if its health write succeeds, keeps the last successful cycle, Credential reports and Tenant, and clears `line` and `rate_limited`. For `auth` recovery and ingest availability, see [Connector health and backfilling](../operator/availability.md#connector-health-and-backfilling). |
| `connectors[].line` | `malformed_source` only: the 1-based line of the bad record. |
| `connectors[].last_successful_cycle_at` | End of the last successful cycle, UTC, to the second. Absent when none has succeeded. |
| `connectors[].rate_limited` | `true` from the first rate limit a cycle meets, shown at once while the instance waits it out, until a cycle meets none or panic recovery clears it, whatever `state` is. Absent otherwise. Table: `RATE_LIMITED`, `true` or `false`. |
| `connectors[].thread_horizon` | `kind: slack` only: the configured `thread_horizon` as a Go duration (`720h0m0s` for 30 days); [replies to older threads are not tracked](connector-deployments.md#replies-to-old-threads-are-not-tracked). |
| `connectors[].thread_reread_window` | `kind: slack` only: D, the newest stretch of history each cycle re-reads for thread activity, as a Go duration; equal to the horizon by default (see [Replies to threads older than D](connector-deployments.md#replies-to-threads-older-than-d)). |
| `connectors[].rescan_window`, `rescan_period` | An instance that runs a trailing rescan (`kind: slack`): how far back and how often it re-reads messages and replies for source edits and deletes, as Go durations (`168h0m0s` and `15m0s` by default); an edit or delete inside the window normally shows within about the period plus one `cycle_interval` when [cycles fit their interval](../architecture/ingester-slack.md#cycle-timing) ([Edits and deletes older than the rescan window](connector-deployments.md#edits-and-deletes-older-than-the-rescan-window)). Absent for `kind: jsonl`; `-` in the table. |
| `connectors[].credential_count` | Every caller: number of configured Credentials. Present only for instances with Credentials. |
| `connectors[].credentials_failing` | Every caller: configured Credentials whose recorded state is Failing, including numeric `0`. An unrecorded Credential is not counted as Failing. Absent, with `credential_count`, for instances without Credentials, including JSONL. |
| `connectors[].credentials` | Admin only: configured Credentials in configuration order, even before health, reports or counts are recorded. A configured but unrecorded entry has `key` and `request_counts`, with no report fields. Stored names no longer configured affect neither this list nor the aggregate counts. The entire array is absent for every non-admin caller, including disabled mode, and for instances without Credentials, including JSONL. |
| `connectors[].credentials[].key` | The Credential's configuration name, never its secret value. A Slack instance has one Credential per configured Reader Key, in `readers` order. |
| `connectors[].credentials[].state` | Present once recorded. Closed set: `ok`, `rate_limited`, `duplicate`, `auth`, `missing_scope`, `tenant_mismatch`, `source_unavailable`, `malformed_source`, `internal`. All except `ok`, `rate_limited` and `duplicate` are Failing. |
| `connectors[].credentials[].poster_id` | Once known, the poster ID the Credential reads as, scoped to the instance (`<instance>:<native-poster-id>`). |
| `connectors[].credentials[].duplicate_of` | For `duplicate` only, the other Credential's configuration key, when known. |
| `connectors[].credentials[].needed_scope` | For `missing_scope` only, the needed scope or comma-separated scopes, when known; `unrecognized` is the fallback for an unrecognized source value. |
| `connectors[].credentials[].request_counts` | One entry per source method this Credential called in the last 60 minutes (the current UTC minute and the 59 before it), ordered by method, never per conversation. Always present, `[]` when no counts are recorded in the window, including before the first cycle and after counts age out. Counts are written at cycle end, so the running cycle is not yet included. |
| `connectors[].credentials[].request_counts[]` | `method` (for `kind: slack` the Web API method), `last_60_minutes` (every attempt: successes, Slack errors, HTTP 429s, server errors, network failures and retries) and `busiest_minute` (the most in any one minute of the window). |
| `connectors[].dm_list_warning` | Generic list-exclusion warning; Slack Readers do not produce it. Every caller sees it, refused, undeclared and disabled-mode callers included. It reflects the last successful recorded listing; a failed listing keeps it, a successful empty report clears it, and it survives a restart. Absent when no exclusions are stored. |
| `connectors[].dm_list_warning.bot_count` | The number of bots left out, at least 1. |
| `connectors[].dm_list_warning.poster_ids` | Admin only: the left-out bots' poster IDs, ascending, because naming them would reveal that those DMs exist. |

| `problem` code | Problem text in `message` |
|----------------|---------------------------|
| `file_unreadable` | `file unreadable` |
| `unparsable` | `not parsable as YAML` |
| `removed_key` | `removed key`; fixed suffix after the key/line: `; use readers: conversations follow the readers' membership` |
| `unknown_key` | `unknown key` |
| `wrong_type` | `value of the wrong type` |
| `empty_value` | `empty value` |
| `required_key_missing` | `required key missing or empty` |
| `unknown_kind` | `unknown instance kind` |
| `path_not_absolute` | `path not absolute` |
| `malformed_name` | `malformed instance name` |
| `reserved_name` | `reserved instance name` |
| `duplicate_name` | `duplicate instance name` |
| `malformed_reader_key` | `reader key not a valid secrets-file key name` |
| `reader_key_is_admin_key` | `reader key names the admin secret's key` |
| `duplicate_reader_key` | `duplicate reader key` |
| `reader_key_shared` | `reader key shared across instances` |
| `malformed_duration` | `malformed duration` |
| `non_positive_duration` | `duration not positive` |
| `cycle_below_minimum` | `cycle_interval below 1s` |
| `budget_not_below_cycle` | `backfill_budget not less than cycle_interval` |
| `reread_window_over_horizon` | `thread_reread_window longer than thread_horizon` |
| `missing_with_instance_data` | `file missing while the database holds instance data` |
| `instance_omitted` | `no entry for an instance that holds instance data` |
| `cycle_not_below_membership_max_age` | `cycle_interval not less than membership_max_age` (the cross-file rule; the full text names both files and both keys) |
| `malformed_poster_id` | `malformed poster ID` (`visibility.yaml`) |
| `malformed_conversation_ref` | `malformed conversation reference` (`visibility.yaml`) |
| `visibility_config_missing` | `visibility config missing` (the whole message; not an invalid config, the mode stays `enforced`) |

The codes `visibility.yaml` shares with `connectors.yaml` (`file_unreadable`,
`unparsable`, `unknown_key`, `wrong_type`, `empty_value`,
`malformed_duration`, `non_positive_duration`) carry the same texts there, in
`visibility config "<path>" invalid: <problem>`. The cross-file message, with
each `, line <n>` left out when that key is unset:

```
connectors config "<path>" and visibility config "<path>" invalid together: cycle_interval not less than membership_max_age (connectors.yaml key cycle_interval, line <n>; visibility.yaml key membership_max_age, line <n>)
```

Several problems report one: `connectors.yaml` first, then `visibility.yaml`,
then the pair. Within `connectors.yaml`, kinds follow table order, excluding
cross-file and visibility-only rows.
Among findings of one kind, the lowest line, then column, wins; a finding
without a known line comes last. Errors identify schema keys and lines,
never supplied values (including Reader Keys). The schemas are in the
operator docs:
[`connectors.yaml`](../operator/connectors.md)
and [`visibility.yaml`](../operator/visibility.md).

#### Cutover Purge

Admin receives `connectors[].cutover_purge` for each enabled Slack instance.
JSONL and every non-admin audience omit the entire key, including in disabled
mode. An applicable instance with no durable purge record shows `pending`,
even before any health row, Tenant or Credential report exists.

The **Cutover Population** is the conversations stored when the purge record
is first created, before its first listing. `N` is its persisted size, not the
current conversation total. The **Purge Set** is the subset of that population
fixed for deletion.

| `state` | `note` | `conversations` | `completed_at` |
|---------|--------|-----------------|----------------|
| `pending`, no refusal | Absent | Absent | Absent |
| `pending`, refusal stands | `would delete all N stored conversations; check the Readers' workspace` | Absent | Absent |
| `running` | Absent | Original fixed Purge Set size | Absent |
| `done` | Absent | Original fixed Purge Set size | Persisted completion time, UTC |

The note disappears when the refusal clears. Once fixed, `conversations`
stays unchanged as work drains and after completion; numeric `0` is present
for an empty set. Completion time stays unchanged on later status reads.
Purge status adds no health or ingest-operationality rule.
CLI JSON and MCP `recall_status` (stdio and HTTP) carry this same scoped block,
with no extra argument.

Admin's per-instance Tenant/purge table follows the request table and precedes
any DM-list table. It has one row per enabled instance with a Tenant or purge,
including either without the other, Credentials or recorded health, in the
connector table's order. Absent values use `-`, fixed zero uses `0`, and
completion uses RFC3339. With no eligible rows the table is omitted. Here
`archive` and `chat` are Slack instances; `work` is a Tenant-only generic instance:

```text
CONNECTOR  TENANT       PURGE    PURGE_CONVERSATIONS  PURGE_COMPLETED       PURGE_NOTE
archive    -            done     0                    2026-10-05T12:00:00Z  -
chat       -            pending  -                    -                     -
work       T0EXAMPLE01  -        -                    -                     -
```

## `recall_status`

Takes no arguments, never refuses, and returns the `availability.Status` struct
`recall status --json` emits, with the same presence rules for every element:
the supervisor block, `query_modes_served`, `semantic_search`, `catch_up`, the
connector deployment elements, the caller block, conversation rows and Topic block,
scoped to the caller declared in the `X-Recall-Principal` header exactly as
the CLI scopes them. Both MCP stdio and HTTP use this same scoped result,
including the public Credential counts, admin-only `credentials` array and
`tenant_id`.

Where the two differ, it is because serve reports its own process: the
[semantic-search switch](surfaces.md#surface-parity), deployment and
admin-secret state it resolved at start, and the connector
entries' `thread_horizon`, `thread_reread_window`, `rescan_window`,
`rescan_period`, configured Credential names and the set of enabled instances
from its own `connectors.yaml`. After an edit without a serve restart, one-shot
`recall status` shows the new values while `recall_status` reports the old.
Both surfaces read the supervisor block and recorded connector health,
Credential reports and Tenant bindings from the same durable state through
core status; for conversation rows see
[Caller-scoped status](status-callers.md#caller-scoped-status).
