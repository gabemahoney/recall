# Availability semantics

How to read the path states `recall status` reports, and what each failure
condition means. The model upgrade, which drives the most complex
availability state, is in the
[upgrade runbook](upgrade-and-availability.md).

## Two-axis binary model

`recall status` reports two independent path states, each binary:

- `operational`: the path's required dependencies pass their availability
  checks. The semantic-search switch still limits the query modes served.
- `not_operational`: one or more required dependencies are reported
  unavailable.

When the query path is `not_operational`, every mode it refuses fails with
the path's reason: every mode in open mode, and in a connector deployment
whose embedder alone is down, all but browse and lexical
([Query modes while the query path is down](#query-modes-while-the-query-path-is-down)),
which status lists in `query_modes_served`, not as a third state. Status and
request admission use the same rule; passing it does not guarantee that an
admitted request succeeds.

With semantic search on, the embedder check is `GET /info`, so a busy
inference queue alone does not mark it down. The query's `POST /embed` can
still fail (see the
[health and inference contract](../architecture/topics-search.md#query-embedding-and-refusals)).

## Semantic search off

`semantic_search: off` in `model_config.yaml` is an explicit choice, never
inferred from a missing or failed embedder or GPU. Serve and one-shot
query/status/annotate skip embedder and chunker resolution, probes and calls,
ignoring `RECALL_EMBEDDER`, `RECALL_TEI_ENDPOINT` and `RECALL_LLM_ENDPOINT`.
The switch's [configuration](setup.md#2-model_configyaml) and
[process lifetime](../reference/surfaces.md#surface-parity) determine when an
edit takes effect.

With the database available and no upgrade in progress, the query path is
`operational` and serves browse and lexical in every deployment, including
open mode. Semantic, hybrid and text without a mode are refused with the
fixed off reason in [Reason strings](#reason-strings), fresh or continued,
including cursors started before off. No refused mode becomes lexical.
Caller checks, request validation and cursor decoding still precede this
refusal ([Retrieval mode](../reference/query.md#retrieval-mode)).

An upgrade or database failure refuses every message-query mode with its
existing reason; upgrade takes precedence over database failure. Status
keeps the off block even then. Served modes describe availability, not caller
access: caller and config refusals still apply.

Ingest reports only its remaining database, upgrade, source and connector
reasons, never sidecar outage reasons. Healthy connectors can keep ingest
`operational`; only an upgrade closes the ingest write gate. Poster,
membership, fetch and annotate keep their existing access and read/write
rules. Browse returns single-message envelopes; lexical still finds stored
chunks, with unchanged ranking and filters. Off creates no new chunks.

## Status is always responsive

`recall status` (CLI) and `recall_status` (MCP) always answer, throughout an
upgrade and with both paths `not_operational`: a down path is data, not an
error.

A database, embedder or chunker probe that panics reports its usual down
reason; a panicking upgrade probe reads as no upgrade in progress. The first
panic per probe per process writes a stack to stderr as
`recall availability: recovered panic in <probe> probe: <value>`, with
`<probe>` one of `database`, `embedder`, `chunker`, `upgrade`, `catch-up`,
`connector health` or `supervisor`; later ones write
`recall availability: <probe> probe still panicking: N additional panics since T`
at most once a minute, and only when another panic occurs. `N` counts the
panics since the previous line for that probe, including the one that
triggers it; no timer or shutdown flushes a pending count, and a new process
starts a fresh allowance. So a down reason whose dependency is healthy is
worth checking stderr for. A `supervisor`
probe that panics or times out shows `"heartbeat": "unreadable"` in the
[supervisor block](../reference/surfaces.md#supervisor-block) and leaves the
paths alone. A failed, panicking or timed-out
[Catch-Up](../reference/status.md#catch-up) read omits only its progress and
affects nothing else. The ingest gate runs the same probes, except
`catch-up`, `supervisor` and `connector health`, before every ingest write,
and proceeds past a probe panic, read error or timeout. A failed, panicking
or timed-out Topic read
omits the [Topic block](../reference/status-callers.md#topic-block) and
affects nothing else.

Status answers every caller and never refuses; in a connector deployment and
under a config problem, what it shows depends on the caller. The tiers and
fields are in
[Caller-scoped status](../reference/status-callers.md#caller-scoped-status).

## Connector health and backfilling

In a connector deployment, status shows each enabled instance's health: its
state (`ok`, `degraded`, `backfilling`, or an error class such as `auth` or
`rate_limited`), the end of its last successful cycle, whether it is being
rate limited and, for a Slack instance, its thread horizon and re-read
window, its rescan window and rescan period. Every caller sees
`credential_count` (configured Credentials) and
`credentials_failing` (those with a recorded Failing state), including zero
failures. Instances without Credentials omit both. Only admin sees the
`credentials` details, including poster identities and per-method request
counts, the instance's Tenant and Cutover Purge status. The fields and
health precedence are in
[Connector deployment status](../reference/status.md#connector-deployment-status).

- **Partial Credential failure is `degraded`.** Usable Credentials keep
  reading; the cycle succeeds with no health detail, and admin's Credential
  reports identify the failures ([Reader states](#reader-states)). A recent
  degraded success keeps ingest operational.
  This connector state is separate from [degraded query modes](#connector-deployments-degraded-query-modes)
  and serve's [`started_degraded` startup flag](../reference/surfaces.md#supervisor-block).
- **Backfilling is healthy.** An instance reports `backfilling` while any of
  its readable conversations is still backfilling, unless a higher-priority
  state applies. Backfill alone never makes the ingest path `not_operational`.
- **Per-conversation progress is in the rows.** Each conversation a caller
  can see has a row whose `backfill` reads `in_progress` until its backfill
  reaches the present, then `complete`, with its fetched and stored counts
  ([Caller-scoped status](../reference/status-callers.md#caller-scoped-status)).
- **Rate limits alone do not make ingest unavailable.** An instance shows `rate_limited` (and
  `"rate_limited": true`, kept under any state that outranks it) as soon as
  its source asks it to slow down, until a cycle meets no limit or panic
  recovery clears the flag. The query path is unaffected. Preserved Credential
  reports can still meet the [ingest-path rules](../architecture/ingester-serve.md#the-ingest-path-rules).
  Slack's [Reader states](#reader-states) explain hold recovery.
- **One unavailable conversation is healthy too.**
  A `conversation_unavailable` error is recorded on that conversation;
  it does not hold the instance in `backfilling` or fail the cycle. The
  incomplete backfill stays `in_progress` and is retried each cycle;
  if it becomes readable, it counts toward `backfilling` again until complete.
  Other conversations are still read.
- **A recovered connector panic records `internal`**, if the health write
  succeeds, preserving the last successful cycle and Credential reports.
  A panic alone does not make ingest unavailable; the
  [ingest-path rules](../architecture/ingester-serve.md#the-ingest-path-rules)
  still apply to those records. See
  [fault containment](serve.md#shutdown-and-fault-containment) for logging
  and retry behavior.
- **What makes the ingest path `not_operational`:** the ordered
  [ingest-path rules](../architecture/ingester-serve.md#the-ingest-path-rules)
  cover auth, total Credential failure even inside five minutes of a success,
  and staleness. The texts are under [Reason strings](#reason-strings).

### Reader states

Each Slack Reader has one recorded state. Admin sees its key, identity and
notes in the [Credential reports](../reference/status.md#connector-deployment-status);
other callers see only the aggregate counts, even with enforcement disabled.
A recorded state does not always mean the Reader can currently read.

| State | Failing? | Meaning, recovery and operator action |
|-------|----------|---------------------------------------|
| `ok` | No | Usable; no action. |
| `rate_limited` | No | A limit was observed this cycle or a per-method hold remains from an earlier cycle. Other eligible Readers can work. A Reader held during authentication cannot read yet. Wait for recovery; check [rate limits and budgets](slack-connector.md#rate-limits) if persistent. |
| `duplicate` | No | Idle while an earlier usable Reader has the same identity. Reevaluation at a new cycle or authentication retry can promote it if that earlier Reader is unavailable; there is no promotion within a call. Check the app identities if distinct Readers were intended. |
| `auth` | Yes | Credential failure; check the four causes below. Authentication retries no sooner than five minutes after the previous attempt. |
| `missing_scope` | Yes | Credential failure; check this Reader's own app against [Reader scopes](setup.md#reader-scopes), add missing scopes and reinstall it. Admin's `needed_scope` note lists validated scopes; `unrecognized` means Slack supplied no recognizable list. Uses the same authentication retry interval. |
| `tenant_mismatch` | Yes | Credential failure; compare the Reader app's workspace with admin's recorded Tenant. Correct the Reader credential; the instance's Tenant is immutable. Uses the same authentication retry interval. |
| `source_unavailable` | Yes | Authentication or listing met a network/server outage. Retry at the next cycle; check connectivity and Slack availability if persistent. |
| `malformed_source` | Yes | Authentication or listing returned an invalid or incomplete answer. Retry at the next cycle; check safe method/error details and any API proxy, without logging response bodies. |
| `internal` | Yes | An unexpected API result or internal operation failed. Retry at the next cycle; check safe serve-log details and the running recall version, without exposing source content or tokens. |

Admin status shows `auth`, not which of these four causes occurred. Have the
operator check them without reading or displaying secret values:

1. **Missing file or key:** verify the configured [secrets-file location](secrets.md#secrets-file-location)
   and the Reader Key in `readers`; confirm the operator stored that key.
2. **Rejected file:** check mode, owner, location and the safe syntax/load
   diagnostics in [Secrets file states](secrets.md#secrets-file-states).
   Fix the reported problem without printing the file.
3. **Wrong token type:** verify the token came from the app's Bot User OAuth
   Token, not a user or rotating token. Follow the
   [OAuth and no-echo storage steps](setup.md#step-2-install-the-app-and-store-the-token).
4. **Slack refusal:** check that app's installation and token validity or
   revocation; use the safe error detail when available. Replace the token
   through the same OAuth and no-echo steps, never from a bot host's files.

If every non-duplicate Reader is Failing, the instance reports `auth` when
all failures are credential states (`auth`, `missing_scope`, `tenant_mismatch`);
otherwise it reports the
first failing non-credential state in configuration order. That failure is
kept through the cycle. Instance `auth` stops reading and uses the runner's
five-minute retry wait; other instance failures retry at the next cycle.
The [ingest verdict](../architecture/ingester-serve.md#the-ingest-path-rules)
is separate from this retry schedule. If an authentication retry itself meets a
transient failure, the stopped runner retries at its next retry boundary.

Each authentication reads that Reader's key afresh, so a correction is
picked up without a restart. Ordinary pacing and authentication caps can
delay recovery further. Holds alone do not mean all Readers are Failing:
authentication, listings and `Posters` lookups wait when no eligible peer
can proceed; conversation calls and `Fetch` lookups return when only holds
prevent progress. These waits can still leave ingest stale.

After recovery, ingest resumes where it stopped. Indexed items remain
queryable. Unrefreshed membership becomes admin-only after
`membership_max_age`; a healthy peer can keep shared
conversations fresh ([Admin-only](../architecture/read-path-visibility.md#admin-only)).

## Upgrade counts are admin-only

The upgrade's done and total counts reach only admin and open mode. In a
connector deployment and under a config problem, every other caller sees the
bare `upgrade in progress`:

| Where | Admin and open mode | Every other caller |
|-------|---------------------|--------------------|
| Status table | `upgrade: re-embedded X of Y` | `upgrade: in progress` |
| Status JSON `upgrade` | `{"in_progress": true, "done": X, "total": Y}` | `{"in_progress": true}` |
| Path reasons in status | `upgrade in progress: re-embedded X of Y` | `upgrade in progress` |
| Query refusals (every mode, fresh and continued) | `upgrade in progress: re-embedded X of Y` | `upgrade in progress` |

Annotate's ingest refusal carries the counts too: in a connector deployment
only admin may annotate, so no other caller reaches it. Before the upgrade
has counted its work (total 0), everyone sees the bare reason. In a
connector deployment, monitor the upgrade by running `recall status` as
admin ([Admin through the CLI](secrets.md#admin-through-the-cli)).

Topic phase progress is admin-only too, including in disabled mode; open
mode has no Topic block. See
[During the Topic re-embed phase](upgrade-and-availability.md#during-the-topic-re-embed-phase).

## Poster and membership reads keep answering

`recall poster list|get|lookup` and `recall_poster_list|get|lookup` answer
whenever the database is readable. Embedder, chunker, connector and upgrade
state do not affect them (a name lookup never calls the embedder), and the
query-path state `recall status` reports does not apply to them: they keep
answering throughout an upgrade and while the query path is
`not_operational`. Under a config problem (`connectors.yaml` invalid, or
missing while the database holds instance data; `visibility.yaml` invalid;
or the pair breaking the cross-file rule), `recall serve` does not start, so
only the CLI commands answer until the problem is fixed. See
[Poster availability and logging](../reference/posters.md#poster-availability-and-logging).

The membership reads (`recall poster conversations`,
`recall conversation members` and their MCP tools) answer on the same terms
throughout an upgrade and while either path is `not_operational`. They
differ in one way: they pass the caller check of a connector deployment, so
a refused caller is refused in any state, and under a config problem every
caller is refused. See
[Membership availability and logging](../reference/membership.md#membership-availability-and-logging).

Fetch (`recall fetch` / `recall_fetch`) also keeps answering through those
outages and upgrades, fresh and continued, when the database is readable and
the caller passes the gate. It
consults no availability provider; an actual database read failure returns
an error and no response. See
[Fetch availability and logging](../reference/fetch.md#availability-and-logging).

In a connector deployment whose embedder alone is down, poster, membership
and fetch reads answer alongside browse and lexical (see
[Connector deployments: degraded query modes](#connector-deployments-degraded-query-modes)).

## Topic availability

Topic operations have their own availability checks, independent of the
message query and ingest paths. With semantic search on and the embedder down,
`add`, `remove`, `delete`, `alias-add`, `alias-remove`, `merge`, `get`, `list`,
`usage`, admin's `owners` and lexical `search` keep working on CLI and MCP.
Semantic and hybrid searches are refused with exactly `embedding backend unavailable`,
bare on MCP and after `recall: ` on the CLI. There is no probe-timeout suffix
and no lexical substitution, even when hybrid's lexical leg would match.

Values added during an outage wait as pending, and values awaiting
re-embedding keep their vectors; both catch up when the embedder returns,
provided serve resolved an embedder at startup.

This tier-6 backend refusal applies only with semantic search on, when the
embedder probe is down, an embed call ends as unavailable, no current Topic
model has been recorded, serve resolved no embedder, or a one-shot CLI search
cannot resolve one. Serve records the current Topic model at a start that
resolves an embedder (the incoming model on an upgrade or resume start, which
Topic searches then use); one-shot calls only read it. A start without a resolved embedder
leaves it unchanged and still runs clean-up and the expired-lease sweep.

When [semantic search is off](../architecture/semantic-search.md#semantic-search-switch),
semantic and hybrid Topic searches get the catalogue's [off refusal](#reason-strings)
after earlier tiers; lexical search and writes work.

Every Topic call requires an available database. An existing database that
cannot be opened or read gives `database unavailable` at tier 2, before
caller and argument checks. With the database available, caller and
targeting checks and all tier-5 argument or cursor validation precede tier
6. The terminal whole-query rejection follows every other check; the exact
texts and conditions are in the
[Topic error catalogue](../reference/topic-overview.md#errors).

An upgrade, a down chunker or tail, no ingest source and connector health
never refuse a Topic call. The message query-path state therefore does not
determine Topic availability; the message-specific rules follow below.
Recovery from an embedder outage permits semantic and hybrid queries again
without restarting a serve whose embedder resolved.

## Query modes while the query path is down

With semantic search on, which retrieval modes a `not_operational` query
path still serves depends on the deployment kind and why the path is down.
With it off, only database and upgrade failures make the query path down,
and both refuse every mode.

### Open mode: all modes fail together

In open mode (no connector instance configured), every retrieval mode
(browse, lexical, semantic, hybrid) returns the same refusal reason whenever
the query path is down, whatever the reason. A caller cannot keep lexical
retrieval serving while semantic is broken.

### Connector deployments: degraded query modes

In a [connector deployment](../reference/connector-deployments.md), enforced
or disabled, the query path is degraded rather than fully refused while all
of these hold: the embedder is down, the database is available and no
upgrade is in progress. Then:

- **Browse and lexical are served** on both surfaces (CLI, MCP), fresh and
  continued. Browse returns single-message envelopes; lexical can return
  stored chunks. A browse or lexical cursor chain continues, including one
  started before the outage.
- **Semantic and hybrid are refused** with `embedding backend unavailable`
  (or its probe-timeout form, `embedding backend unavailable: timeout after
  <duration>`), with the same bytes and `request_id` placement as any other
  availability refusal
  ([Query-refusal request id](../reference/query-results.md#query-refusal-request-id)).
  A query with text and no mode is a semantic query and is refused. A
  semantic or hybrid continuation is refused like a fresh query, carrying
  its cursor's `request_id`. Hybrid never runs as lexical: an unserved mode
  is refused, never substituted.
- **Everything else keeps working**: poster reads, membership reads, fetch,
  annotate, status and ingestion. Connector cycles keep storing messages and
  refreshing membership and posters. Messages stored during the outage are
  reachable through browse and lexical at once; their chunking and embedding
  are queued and catch up after the embedder recovers, with no
  `recall serve` restart. The ingest path stays `not_operational` with the
  embedder reason until then.
- **Caller checks still run first.** A refused caller gets its caller
  refusal, not the availability refusal
  ([Caller refusals](../reference/connector-deployments.md#caller-refusals)).
- **Status lists the served modes** in `query_modes_served`
  ([JSON shape](#json-shape)).

A connector deployment without `visibility.yaml` is still a connector
deployment, so the rule applies to it: admin reads get browse and lexical,
every other read is refused first with `visibility config missing`, and
status shows `query_modes_served` next to its `config_problem` block.

Outside those preconditions nothing changes: a database outage or an upgrade
in progress refuses every mode in every deployment, and under a config error
(an invalid config file, the pair breaking the cross-file rule, or a missing
`connectors.yaml` over instance data) every query is refused by the caller
checks. A chunker outage never makes the query path `not_operational`, so it
never affects queries.

`recall serve` resolves the deployment kind when it starts, so an install
that becomes a connector deployment gets this rule on the MCP surface at the
next serve start; a one-shot `recall query` resolves the kind on each
invocation.

## Failure matrix

Poster, membership and fetch reads follow
[their database/caller rules](#poster-and-membership-reads-keep-answering),
independently of these path states.

| Condition | Query path | Ingest path | Notes |
|-------------------|-----------|-------------|-------|
| Semantic search off | `operational` unless database/upgrade refuses | Determined by database, upgrade, ingest source and connector health | Browse and lexical in every deployment; semantic/hybrid refused with the [off reason](#reason-strings). Sidecars affect neither path. |
| Embedding backend (TEI) down, semantic search on | `not_operational` — reason: `embedding backend unavailable` | `not_operational` — reason: `embedding backend unavailable` | Open mode refuses every query mode; a connector deployment serves browse and lexical ([degraded query modes](#connector-deployments-degraded-query-modes)). Topics refuse only semantic and hybrid search ([Topic availability](#topic-availability)). |
| Chunking backend (llama-server) down, semantic search on | `operational` | `not_operational` — reason: `chunking backend unavailable` | Query is unaffected. The ingest pipeline is not draining, but events are durably queued, not dropped; the queue drains once the chunker recovers. Connector instances keep storing new messages. |
| Chunker or embedder up but refusing a chunk or summary row's requests (e.g. a prompt over the chunker's context) | `operational` | `operational` | Not shown in status; other rows keep draining. Chunk rows work around the refusal and complete; a summary row is marked failed after 3 refusals of its own. A sidecar that refuses every request fails no row: the rows wait until it is fixed. See [Chunk and summary worker log lines](sidecars.md#chunk-and-summary-worker-log-lines). |
| No connector instance configured (open mode, a config error, or a connector deployment whose `connectors.yaml` lists no instance) | `operational` | `not_operational` — reason: `no ingest source configured` | Query is unaffected. Nothing ingests until an instance is declared in [`connectors.yaml`](connectors.md) (or, under a config error, the file is fixed) and serve restarts. A deployment with at least one instance configured, enabled or not, never reports it. |
| Upgrade in progress | `not_operational` — reason: `upgrade in progress: re-embedded X of Y` | `not_operational` — reason: `upgrade in progress: re-embedded X of Y` | Counts once `total > 0`, for admin and open mode only ([Upgrade counts are admin-only](#upgrade-counts-are-admin-only)). |
| Connector instance credentials refused (`auth`) | `operational` | `not_operational` — reason: `connector instance "<name>": auth error` | Indexed data stays queryable; the instance heals itself once the token is fixed ([Connector health and backfilling](#connector-health-and-backfilling)). |
| All Readers failing under the [configured-Credential predicate](../architecture/ingester-serve.md#the-ingest-path-rules) | `operational` | `not_operational` immediately, even after a recent success | Auth takes precedence; otherwise the [all-credentials-failing reason](#reason-strings) applies. Indexed data keeps its existing caller and membership rules. |
| Connector instance rate limited | `operational` | Determined by the [ingest-path rules](../architecture/ingester-serve.md#the-ingest-path-rules) | The limit alone does not make ingest unavailable; preserved Credential reports and the last success still apply ([Connector health and backfilling](#connector-health-and-backfilling)). |
| SQLite unavailable | `not_operational` — reason: `database unavailable` | `not_operational` — reason: `database unavailable` | The status endpoint itself still answers even when the database is unreachable. Every Topic call is refused ([Topic availability](#topic-availability)). |

## Reason strings

The exact reason strings emitted are:

| Constant | Value |
|----------|-------|
| Semantic search off | `semantic search is off: no embedder is configured; browse and lexical are served; to turn it on, install an embedder and set semantic_search: on in model_config.yaml` |
| Embedder down | `embedding backend unavailable` |
| Chunker down | `chunking backend unavailable` |
| No connector instance configured | `no ingest source configured` |
| Database unavailable | `database unavailable` |
| Upgrade in progress (no count yet, or counts withheld from the caller) | `upgrade in progress` |
| Upgrade in progress (with count; admin and open mode only) | `upgrade in progress: re-embedded X of Y` |
| Connector instance in auth error | `connector instance "<name>": auth error` |
| Connector instance meeting the total Credential failure rule | `connector instance "<name>": all credentials failing (state <state>)` |
| Connector instance with no successful cycle within 5 minutes, no health recorded | `connector instance "<name>": no successful cycle within 5 minutes` |
| Connector instance with no successful cycle within 5 minutes, health recorded | `connector instance "<name>": no successful cycle within 5 minutes (state <state>)` |
| Connector health could not be read | `connector health unavailable` |

`no ingest source configured` applies to the ingest path only, when no
connector instance is configured: in open mode, under a config error (whose
instances are unknown), and in a connector deployment whose
`connectors.yaml` lists no instance. Upgrade and database reasons, then
embedder and chunker reasons while on, each name the ingest path before it.
A deployment with at least one instance configured, enabled or not, never
reports it.

The connector reasons apply to the ingest path only, in a connector
deployment. Per-instance reasons name enabled instances only;
`<state>` is the instance's recorded state (see
[Connector deployment status](../reference/status.md#connector-deployment-status)).
They contain no Credential keys, identities or notes.
`connector health unavailable` names no instance: the read of every enabled
instance's health failed, timed out or panicked. The ingest path carries one
reason, chosen in this order:

1. Upgrade, database, embedder and chunker (while on), then no ingest source
   win over every connector reason. The off reason never names the ingest
   path.
2. Otherwise `connector health unavailable`, when the read failed.
3. Otherwise the first enabled instance, by name, that forces a reason. For
   one instance, `auth error` wins over `all credentials failing`, which wins
   over `no successful cycle within 5 minutes`; the
   [ingest-path rules](../architecture/ingester-serve.md#the-ingest-path-rules)
   define when each applies.

These strings are identical across both surfaces (CLI, MCP). The
query-refusal gate uses the same constants as the status surface, so
`recall query` exits with the same reason string that `recall status` shows
in its query path or, for an off refusal, its `semantic_search` block.

## JSON shape

During an upgrade, as admin or in open mode:

```json
{
  "query": {
    "state": "not_operational",
    "reason": "upgrade in progress: re-embedded 42 of 1000"
  },
  "ingest": {
    "state": "not_operational",
    "reason": "upgrade in progress: re-embedded 42 of 1000"
  },
  "upgrade": {
    "in_progress": true,
    "done": 42,
    "total": 1000
  }
}
```

Every other caller in a connector deployment, or under a config problem,
gets the bare reasons and `{"in_progress": true}` (see
[Upgrade counts are admin-only](#upgrade-counts-are-admin-only)).

In a connector deployment whose embedder alone is down
([degraded query modes](#connector-deployments-degraded-query-modes)),
status adds `query_modes_served` after `ingest`, listing the modes still
served:

```json
{
  "query": {
    "state": "not_operational",
    "reason": "embedding backend unavailable"
  },
  "ingest": {
    "state": "not_operational",
    "reason": "embedding backend unavailable"
  },
  "query_modes_served": ["browse", "lexical"]
}
```

The status table shows it as one line right after the path table, before
any upgrade line:

```
PATH    STATE            REASON
query   not_operational  embedding backend unavailable
ingest  not_operational  embedding backend unavailable
query modes served: browse, lexical
```

With semantic search off and an operational query path, every deployment
also shows `query_modes_served`, followed immediately by `semantic_search`.
For example, in open mode:

```json
{
  "query": {"state": "operational"},
  "ingest": {"state": "not_operational", "reason": "no ingest source configured"},
  "query_modes_served": ["browse", "lexical"],
  "semantic_search": {
    "state": "off",
    "reason": "semantic search is off: no embedder is configured; browse and lexical are served; to turn it on, install an embedder and set semantic_search: on in model_config.yaml"
  }
}
```

`semantic_search` is present only while off, for every caller, including
under a config problem or with the database down or an upgrade in progress.
Those last two conditions omit `query_modes_served`; the off block stays
after `ingest`, before later fields. Its reason is a separate table line
after the served-modes position ([Status](../reference/status.md#semantic-search-off)).
While on, `query_modes_served` appears only for the degraded connector rule
above, never in open mode or under a config error. All on-state output stays
unchanged when no Catch-Up is shown.

(The connector-deployment fields that follow are left out of these
examples.) `reason` is omitted from the JSON when the path is `operational`
(JSON `omitempty`). `upgrade` is omitted when no upgrade is in progress.
`supervisor` is present only when a supervisor has written its state to the
queried state directory; its fields are in the
[surface reference](../reference/surfaces.md#supervisor-block). `mode`,
`mode_warnings`, `config_problem`, `admin_secret`, `connectors`, `caller`,
`conversations` and `topics` are present only in a connector deployment or
under a config problem; see
[Connector deployment status](../reference/status.md#connector-deployment-status)
and
[Caller-scoped status](../reference/status-callers.md#caller-scoped-status).

The query and ingest `state` serialize as exactly `"operational"` or
`"not_operational"`.
