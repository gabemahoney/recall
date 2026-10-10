# Read-path visibility

Scope: the visibility decision every core message read and annotate
takes, how a caller's decision is derived, where it is enforced, the
rules it holds on each path, what caller-scoped status shows
(§9) and what the membership reads answer (§9a). The decision is
defined in [`internal/core`](../../internal/core/visibility.go); the
store-level restriction it converts to is in
[`internal/store`](../../internal/store/visibility.go).

The deployment modes, `visibility.yaml`, the enforcement latch and the
access gate's refusal order, which decide whether a read gets a
decision at all, are in §2a. Who an accepted caller is, and what it
sees, are in §2b.

---

## 1. The decision

A visibility decision (`core.Visibility`) is one of two things:

- **Open** (`core.OpenVisibility`): every row is visible. Open is an
  explicit choice; there is no implicit see-everything default.
- **Restricted** (`core.RestrictedVisibility`): only the rows of a set
  of conversations are visible. A conversation is keyed by
  (source, scope): for a connector item, the instance name and the
  conversation's native ID; for legacy and corpus items, their existing
  source and scope. An empty set is a valid decision that sees nothing.
  A key with an empty scope matches nothing, and an item with no scope
  belongs to no conversation, so a restricted decision never sees it.

The zero value is "no decision". It is never read as open.

A third form, **gated** (`core.GatedVisibility(d)`), is the caller
gate's outcome on deployment `d`, still to be taken. It is what every
surface passes to a message read or an annotate. The entry point runs
the gate (§2a) against the request's own declaration and the database
as it is then, and replaces the gated decision with the outcome before
anything else runs: a refusal, or one of the two explicit decisions
above. A gated decision is never converted to a store restriction
unresolved.

An explicit decision (open or restricted) carries no deployment state,
and the deployment carries no decision. The gated form is the one
place they meet, and only until the gate has run.

## 2. Fail closed

`core.Query`, `core.QueryPage`, `core.QueryPageStateDir`,
`core.Annotate` and `core.AnnotateStateDir` take the decision as a
required parameter, as does the operator forget path
(`serve.ForgetSlackChannel`). Given no decision, each returns
`*core.MissingVisibilityError` (which unwraps to
`core.ErrVisibilityMissing`) and reads no data. Its text is fixed and
carries no message-derived data and no conversation identifier. It is
not an access refusal: it does not unwrap to `core.ErrAccessRefused`.

The deployment is part of the required parameter, so a call cannot
reach open access by leaving it out:

- **Open access has two routes only:** the gate's outcome (a gated
  decision in open or disabled mode, or for admin), or an explicit
  `core.OpenVisibility` passed by a path that is open by design (§4)
  or by a test.
- **An unresolved deployment fails closed.** A `Deployment` whose
  `Kind` is the zero value (never resolved) or unknown refuses every
  call. An annotate is refused first, by its admin-only check, with
  `admin caller required`, whatever is declared (§8); every other call
  is refused at the gate with `caller identity missing` when nothing is
  declared, `caller not recognized` otherwise. It never grants admin, open
  access or an accepted caller. A hand-built `serve.Runtime` whose
  `Deployment` is zero therefore refuses every message read and
  annotate.
- **The deployment options only narrow.** `core.WithDeployment`
  (query) and `core.WithWriteDeployment` (annotate) run the same gate
  beside an explicit decision. A refusal refuses; otherwise the call
  proceeds under the narrower of the two (open yields the other; two
  restricted sets yield their intersection), never the wider.

`core.Status` takes no decision. It takes a status audience, built by
the same caller classification the gate uses (§9). Status always
answers, so no caller state is an error there. The zero audience is
never read as open: it withholds every admin-only field and adds
nothing.

## 2a. Deployment modes, the latch and the refusal order

A state directory is open, a connector deployment (enforced or
disabled), or under a config error. The mode decides what a message
read or an annotate does before anything else it does. One evaluation
in [`internal/core`](../../internal/core/deployment.go)
(`core.LoadDeploymentConfig`, then one of the resolvers) decides it from
four inputs: `connectors.yaml` (through the
[connector configuration](ingester.md#1h-connector-configuration)
loader and its instance-data probe), `visibility.yaml`, the cross-file
rule between the two, and the enforcement latch. `recall serve`
evaluates once, at start; one-shot `query`, `annotate`, `status` and
the poster reads evaluate on every invocation. Nothing else,
environment variables and Slack credentials included, is an input.

### The modes

- **Open mode:** no instance is configured and the latch is unset.
  Every surface behaves exactly as it does without connectors: no
  refusal, no extra status output, and evaluating writes nothing. An
  absent, empty or `enforce: false` `visibility.yaml` changes nothing
  here.
- **Connector deployment:** an instance is configured, enabled or not,
  or the latch is set. `visibility.yaml` decides only its mode, never
  whether the directory is one:
  - **Enforced:** `visibility.yaml` does not say `enforce: false`
    (including when it is missing, see
    [Invalid or missing config never widens access](#invalid-or-missing-config-never-widens-access)).
  - **Disabled:** a present, valid `visibility.yaml` says
    `enforce: false`. Everyone sees everything: every read proceeds,
    declared or not, through the explicit open decision (§1). Annotate
    stays admin only (§8). The operator is told every time: a fixed warning
    line goes to stderr at every serve start and on every CLI read
    (`query`, `poster list|get|lookup`, `poster conversations`,
    `conversation members`), and status reports mode
    `disabled` with the same text in `mode_warnings` (the table adds a
    `mode warning:` line). Status and `annotate` write no stderr
    warning; status carries it in-band, so stdout, `--json` and MCP
    results stay identical across surfaces.

The legacy Slack tail never counts. Legacy items, a running tail or
Slack credentials never make a directory a connector deployment.

### `visibility.yaml`

The operator how-to (an example, when to use each key, disabled mode and
recovery) is in the
[setup guide](../operator/setup.md#3d-visibilityyaml).

- **One file, one path helper.** The file sits at the state-directory
  root, beside `connectors.yaml`. `config.VisibilityConfigPath` is the
  only place its path is spelled; the loader, error text and testkit
  resolve it through that helper.
- **Keys and defaults.**

  | Key | Value | Default |
  |-----|-------|---------|
  | `enforce` | boolean | `true` |
  | `grants` | poster ID → list of conversation references the poster may also see | none |
  | `denies` | poster ID → list of conversation references the poster never sees | none |
  | `human_callers` | list of poster IDs of humans accepted as callers | none |
  | `membership_max_age` | positive Go duration; an older membership snapshot is stale | `15m` |

  Poster IDs and references are checked by
  [`internal/ident`](../../internal/ident)'s rules and nowhere else.
  How caller resolution and the visible set use `grants`, `denies`,
  `human_callers` and `membership_max_age` is in §2b.
- **An empty file is every default.** A file holding only whitespace,
  comments or null is valid and means enforced with no grants, denies
  or human callers and a 15-minute `membership_max_age`. `grants`,
  `denies` or `human_callers` given with no value is none. An absent
  file also yields every default, but is told apart from an empty one
  (`VisibilityConfig.Present`): in a connector deployment its absence
  is the "visibility config missing" condition.
- **Install writes the empty file only before any connector exists.**
  `make install` runs the hidden `recall install visibility-config`,
  which never touches a present file and writes the empty one only when
  `core.ClassifyInstallStateDir` says the directory is not a connector
  deployment. That classification is
  `ResolveDeploymentStateDirReadOnly`'s answer, with no second latch
  read, so it never creates or migrates the database. A connector
  deployment, or a state that cannot be established (a config error, a
  database that cannot be read), gets a warning and no file, so a
  deleted file is never silently recreated
  ([setup guide](../operator/setup.md#empty-visibilityyaml)).
- **Invalid classes.** Decoding is strict. The file is invalid when it
  cannot be read, is not one YAML document or repeats a key (a poster
  listed twice under `grants` included), has an unknown root key, has
  a value of the wrong shape, has an empty value (`enforce` or
  `membership_max_age` with no value, a `grants` or `denies` entry
  with no list, or an empty list item), has a malformed poster ID (as
  a `grants` or `denies` key or a `human_callers` entry) or a
  malformed conversation reference, or has a `membership_max_age`
  that is not a Go duration or is not positive.
- **Errors never echo a value.** The error reports one problem, chosen
  as [`connectors.yaml`'s are](ingester.md#config-errors-never-echo-a-value):
  the highest-precedence kind (in the order above), then the earliest
  position. Its one line, built by `config.FormatVisibilityConfigError`,
  is `visibility config "<path>" invalid: <problem>`, followed by
  ` (key <key>, line <n>)` with whichever apply. The key is a root
  schema key, never one the operator typed, so not even a poster ID
  appears. The kinds it shares with `connectors.yaml` use that file's
  codes and texts; the two of its own are `malformed_poster_id`
  (`malformed poster ID`) and `malformed_conversation_ref`
  (`malformed conversation reference`).
- **Load rule.** `recall serve` loads the file once, at start, and
  keeps that snapshot for its lifetime: nothing re-reads, stats or
  watches it. An edit or a deletion therefore never changes a running
  serve; it takes effect at the next start. This is what keeps access
  from widening while serve runs: deleting the file cannot open
  anything to serve's callers, and the next start applies the missing-
  file rule below. A one-shot CLI command reads the file on every
  invocation, so it always applies the file as it is.
- **The latch is not its business.** `visibility.yaml` never sets,
  clears or otherwise affects the latch.

### The cross-file rule

The effective `cycle_interval` in `connectors.yaml` must be less than
the effective `membership_max_age` in `visibility.yaml` (`15m` when it
is unset). Membership is refreshed once per cycle
([the generic connector core](ingester.md#1d-the-generic-connector-core)); a cycle at or above
the max age would let a healthy instance's membership go stale between
two refreshes.

- **It needs both files**, so neither loader applies it.
  `config.CheckConfigPair` is the one place it lives, run after both
  files are valid on their own.
- **It applies in every mode and with either file absent.** An absent
  file contributes its default (`cycle_interval` `2m`,
  `membership_max_age` `15m`), and the defaults satisfy the rule. A
  `visibility.yaml` whose `membership_max_age` is `2m` or less, with
  `cycle_interval` unset, breaks it even in open mode.
- **A pair that breaks it is a config error** with exactly the effects
  of an invalid file (below). Its one line, built by
  `config.FormatConfigPairError`, names both files and both keys and
  never either duration: `connectors config "<path>" and visibility
  config "<path>" invalid together: cycle_interval not less than
  membership_max_age (connectors.yaml key cycle_interval, line <n>;
  visibility.yaml key membership_max_age, line <n>)`, each line left
  out when that key is unset. Its status code is
  `cycle_not_below_membership_max_age`.

### The latch

The latch is stored in its own table (migration 009). Any recall
process that evaluates a valid configuration whose `connectors.yaml`
declares at least one instance sets it: serve at start, and one-shot
`query`, `annotate`, `status` and the membership reads (`poster
conversations`, `conversation members`) on every invocation. Setting it again
changes nothing; its time is the first set. The poster reads'
disabled-mode check, the admin check on every `recall ingest …`
command, and the operator's secrets-exposure check evaluate read-only
and never set it.

The latch is never cleared. Removing `connectors.yaml`, or every
instance from it, never returns the directory to open mode. A config
error never sets the latch. A missing database, or one older than
migration 009, reads as unset, and that read opens the database
read-only and creates nothing.

### Invalid or missing config never widens access

A config error is any of: an invalid `connectors.yaml`, a missing one
while the database holds instance data
([instance names are permanent](ingester.md#instance-names-are-permanent)),
an invalid `visibility.yaml`, or a pair that breaks the cross-file
rule. Several at once report one, checked in that order:
`connectors.yaml` (its name-permanence check included), then
`visibility.yaml`, then the pair. A config error applies in every
mode: under it the mode is undetermined, it is never treated as open
or disabled (an invalid file that says `enforce: false` included), and:

- **Serve** refuses to start. It evaluates before anything is written,
  prints one stderr line, `recall: <text>` with the problem's one
  formatter line, and exits 1. No invocation-log row is written and
  the database is unchanged (a read-only probe may leave empty
  `-wal`/`-shm` files, [ingester.md §1h](ingester.md#instance-names-are-permanent)).
  Serve's `topics.yaml` check runs right after this evaluation, also
  before anything is written, but it is not part of the read gate: an
  invalid `topics.yaml` is never a config error here, no other command
  reads the file, and status never reports it
  ([setup.md §3g](../operator/setup.md#3g-topicsyaml)).
- **CLI `query` and the membership reads** refuse with that text, for
  every caller, admin included (step 1 below). CLI `annotate` refuses
  admin with it too; every other caller stops earlier, at annotate's
  admin-only check (§8).
- **Poster reads** (`recall poster list|get|lookup`) keep working.
- **`status`** exits 0 and reports mode `undetermined` and the config
  problem, so an operator can see what to fix. It still fails, like a
  store that cannot be opened, if the database probe itself fails.

A **missing `visibility.yaml` in a connector deployment** is not a
config error: the configuration is known and valid, and the mode is
enforced. It is the "visibility config missing" condition:

- every non-admin read is refused with the fixed text
  `visibility config missing` (step 3 below); admin proceeds (a non-admin
  annotate stops earlier, at its admin-only check, §8);
- serve starts normally, and poster reads keep working;
- status reports it in `config_problem` (code
  `visibility_config_missing`, the file's path, and the refusal text
  as the message) with mode `enforced`.

Serve fixes its mode at start. A later edit to either file, a
deletion, or a latch set by another process does not change a running
serve; it takes effect at the next start. Serve's `recall_status`
reports the state evaluated at start, so only the CLI ever reports
`undetermined`, and only the CLI reports a `visibility.yaml` deleted
while serve runs.

Status shows `mode` (`enforced`, `disabled` or `undetermined`),
`mode_warnings` (disabled mode only), `config_problem` and
`admin_secret` (the admin secret's state,
[Secrets](engineering-best-practices.md#secrets)) only in a connector
deployment or under a config error, and the connector health block
([ingester.md §1j](ingester.md#1j-connectors-in-serve)) only in a
connector deployment with an enabled instance. For a cross-file
problem, `config_problem` names `connectors.yaml` and `cycle_interval`
in `file`, `key` and `line`, and `visibility.yaml` and
`membership_max_age` in `pair_file`, `pair_key` and `pair_line`; a
line is absent when its key is unset. In a connector deployment or
under a config error, status also carries the caller block and the
conversation rows the caller may see (§9). Open-mode status output is
unchanged.

### The refusal order

Every message read (`query` in every mode, fresh and continued), every
membership read (§9a) and every `annotate` passes one gate first,
before the availability gate (membership reads have none). An
`annotate` passes its admin-only check (§8) just before the gate, so in
a connector deployment or under a config error only admin reaches it.
The gate is in [`internal/core`](../../internal/core/access.go): the
entry points take it from a gated decision (§1) through
`accessDecision`, the single enforcement point (over the store they
were given), and `Deployment.CallerVisibilityStateDir` (over the state
directory's database, read-only) exposes it to a binding that must
refuse before it builds anything else. `classifySteps` runs steps 1 to 4. It takes the caller's declaration
(`core.CallerDeclaration`, see
[Recorded deviation: caller declaration](engineering-best-practices.md#recorded-deviation-caller-declaration))
and yields a refusal or the decision the call proceeds under. The
first step that applies decides:

- **Step 1, config error.** The refusal text is the config problem's
  one formatter line (`connectors.yaml`, `visibility.yaml` or the
  pair), for every caller, admin included.
- **Step 2, admin.** In an enforced connector deployment where the
  admin secret's state is `present`
  ([Secrets](engineering-best-practices.md#secrets)), a declaration
  equal to the admin secret proceeds as admin. This compare runs
  before any other caller check.
- **Step 3, visibility config missing.** In a connector deployment
  without `visibility.yaml`, every other call, declared or not, is
  refused with `visibility config missing`.
- **Step 4, nothing declared.** The refusal text is
  `caller identity missing`.
- **Step 5, not an accepted caller.** The declaration is resolved
  (§2b). One that is not an accepted caller is refused with
  `caller not recognized`, the same value whatever the cause, and so
  is a wrong admin secret.
- **Step 6, accepted caller.** The call proceeds under the caller's
  restricted decision, its visible set (§2b), which may be empty.

Steps 5 and 6 are `resolveAudience`, the one place a non-admin
declaration is judged, and the seam where an authentication check of
the claim goes.

In open mode the gate yields the open decision: the declaration is
ignored and the secrets file is not read. In disabled mode only step 1
applies, and a connector deployment has no config error, so every call
proceeds under the open decision. A deployment of the zero or an
unknown kind fails closed (§2).

What the gate reads:

- **Steps 1 to 4 read nothing.** They are a function of the resolved
  deployment (with its loaded admin secret and `visibility.yaml`) and
  the declaration.
- **Steps 5 and 6 read the database, per request.** They read the
  poster record and the poster's fresh current memberships every time
  they run; nothing is cached between calls. The store-backed entry
  points read the store they were given. The state-directory entry
  points, and the CLI's early checks, read the database opened
  read-only, and only when a declaration reaches step 5: a refusal
  never creates, migrates or writes a database, and a missing database,
  or one older than the connector schema, reads as empty, so every
  declared poster is unknown.
- **A failed read is not a refusal.** It fails the call, closed, with
  an error prefixed `core: caller resolution` that never carries the
  declared value.

**A bridge with no declaration.** The stdio MCP bridge sends the
declaration it was launched with on every forwarded call; launched
without one, it starts normally and sends none. In an enforced
connector deployment with valid config and `visibility.yaml` present,
every message read and membership read (§9a) it forwards therefore
stops at step 4 with `caller identity missing`, and every annotate at
its admin-only check with `admin caller required` (§8). The poster
record reads still work (§12).

Admin invariants:

- **Constant-time compare.** `adminSecretMatches` hashes the secret and
  the declaration to SHA-256 digests and compares the digests with
  `subtle.ConstantTimeCompare`, so the compare time depends on neither
  value's content nor their common prefix, and there is no early length
  check: the two fixed-size digests are compared in constant time.
  (Hashing time grows with the length of the caller's own declaration
  only.) Neither value nor digest
  leaves the function.
- **A wrong secret is an unknown ID.** A declaration that does not
  match goes on to step 3, 4 or 5 exactly as it would with admin
  disabled. The refusal value, and so every surface's bytes and exit
  code, is the same for a wrong secret and an unknown ID. No refusal
  text mentions admin.
- **No well-known admin name.** Admin is recognised only by the secret
  value; there is no reserved ID that means admin, and admin is
  disabled unless the state is `present`.
- **Admin sees everything explicitly.** Admin reads through the
  explicit open visibility decision (`core.OpenVisibility`, §1). The
  gate never widens a decision.
- **Where the secret is read.** CLI `query`, `annotate` and the
  membership reads use the
  secrets file read of that invocation; MCP uses serve's start-time
  read (a change takes effect at the next serve start).

What a refusal carries:

- **Fixed text only.** The texts echo no value: a config problem's
  text carries none, and the step 3, 4 and 5 texts are constant. No
  declared value is ever rendered, logged or stored.
- **Nothing else.** No items, no counts, no `request_id` line. Gate
  refusals omit the `request_id` line on both surfaces; availability
  refusals, which come after the gate, keep theirs.
- **The query log.** While the query log is on, a fresh query refused
  at step 3, 4 or 5 writes one refused `query_log` row: a new request
  id that is never rendered, the refusal text as the reason, no
  `query_results` rows, `k` as requested (the default when none is
  given) and the effective mode (the requested one when it is
  invalid). Step 3 happens in a known, valid configuration, so it logs
  as the caller refusals do. The declaration is not part of the row. A
  refused continuation, a refused `annotate`, and any refused query
  with logging off write no row. A config-error refusal (step 1)
  writes no row and never opens the database. A logged refusal opens
  an existing database to write its row and never creates one
  (`core.CheckQueryAccessStateDir`).
- **Not an invocation-log rejection.** A refusal writes no
  `invocation_log` row; the five rejection classes are unchanged.
- **One text, two renderings.** MCP returns the text as a tool error;
  the CLI prints `recall: <text>` on stderr and exits 1. The two are
  byte-identical apart from the `recall: ` prefix, as
  [Surface parity](engineering-best-practices.md#surface-parity)
  requires.
- **First.** The gate runs before the availability gate, before any
  embedder call, before the ingest gate on annotate, before cursor
  decode and before any message is read. The CLI `query` runs it
  before it builds its availability provider. A continued query with a
  cursor issued in open mode is refused once the directory becomes a
  connector deployment, unless it is in disabled mode.
- **First within core.** The bindings check a request's shape before
  they call core: a malformed request is rejected there (stamped
  `cli_validation` on the CLI, `mcp_handler` on MCP) before the gate
  runs, and before annotate's admin-only check, whoever the caller is.
  An undeclared caller sending a malformed request therefore gets the
  validation error, not `caller identity missing`, and the CLI writes
  no disabled-mode warning for it. The refusal order applies to
  well-formed requests. Only the bindings' own checks come first:
  annotate's payload checks are core's and run after its admin-only
  check, the gate and the ingest gate (§8).

Operator commands do not pass this gate; they pass their own admin
check ([Operator commands](#operator-commands)), the check annotate
also takes (§8).

### Operator commands

Every `recall ingest …` command (today `ingest slack forget`) passes one
check, `core.Deployment.AuthorizeOperator` in
[`internal/core`](../../internal/core/operator.go), before its body
runs (annotate takes the same check on both surfaces, §8):

- **Open mode.** Every call proceeds. The declaration is ignored, the
  secrets file is not read, and output and exit codes are unchanged.
- **Connector deployment, enforced or disabled, or a config error.**
  A config error is any invalid recall config file, an invalid pair, or
  a missing `connectors.yaml` over instance data. Only a declaration
  equal to the admin secret, with the secret's state `present`
  ([Secrets](engineering-best-practices.md#secrets)), proceeds. Every
  other call, declared or not, a wrong admin secret included, is
  refused with `admin caller required`. Disabled mode does not open the
  commands to everyone. Unlike step 1 of the
  [refusal order](#the-refusal-order), a config error does not refuse
  admin: admin may run an operator command to repair the state
  directory.
- **Zero or unknown deployment kind.** Fails closed with the same
  refusal.

The check reads nothing itself. Before it runs, the CLI resolves the
state directory and the deployment read-only (no latch is set, and no
database is created, migrated or written) and, in a connector
deployment or under a config error, loads the admin secret through the
CLI's secrets-file loader. A rejected or insecure secrets file writes
its fixed message line to stderr before the refusal. A failure to
resolve the state directory or the deployment fails the call closed
with that error.

What a refusal carries:

- **Fixed text only.** The CLI prints `recall: admin caller required`
  on stderr and exits 1, with nothing on stdout. The text never echoes
  the declared value or says why a declaration did not match.
- **Nothing changed.** The command's body never runs, so nothing is
  deleted and no high-water mark is cleared.
- **Not an invocation-log rejection.** The five rejection classes are
  unchanged.

Where the check sits, in order:

1. Cobra's parsing: flags and the positional-argument count, so a
   missing argument stays a `cli_parse` rejection.
2. The root pre-run.
3. The refusal of a `--state-dir` given with an empty or whitespace-only
   value (see the [global flags](../reference/surfaces.md#cli-recall)).
   `buildRootCmd` installs that check last, so it wraps the other two
   and runs before anything resolves the state directory.
4. The caller-flag validation, which resolves the declaration, as it
   does for the reads.
5. The admin check.
6. The command's own body: argument validation, state access and any
   store open.

It is not the read gate: steps 3 to 6 of the
[refusal order](#the-refusal-order) never apply, and the check reads no
poster or membership record.

The mechanism is an annotation on the `ingest` command. At
registration, `installAdminGate` walks the command tree and wraps every
runnable command under an annotated ancestor, so a leaf added to the
subtree later is gated with no code at its definition. No non-root
persistent pre-run hook is used; `TestNoNonRootPersistentPreRun`
(`cmd/recall/persistentprerun_guard_test.go`) guards that, and
`TestInstallAdminGate_GatesEveryRunnableUnderTheAnnotation`
(`cmd/recall/admingate_test.go`) checks every runnable command under
the annotation is gated.

Forget acts on legacy items only. Its enumeration selects source
`slack`, a reserved name no connector instance may take, so no
connector item matches, and it never touches a poster, name or
membership record. Behind the admin check it passes the open decision
(§12).

The check is pinned by `internal/core/operator_test.go` (every
deployment kind, secret state and caller),
`cmd/recall/ingest_admin_gate_test.go` (every caller in every
connector and config-error state: the exact refusal, empty stdout and
nothing changed, admin proceeding; every runnable `ingest` command
refusing; open mode ignoring caller flags),
`cmd/recall/secrets_readers_test.go` (`ingest` reads the secrets file
in a connector deployment or under a config error only, its message
line ahead of the refusal, open mode byte-identical),
`cmd/recall/rejection_classify_test.go` (a missing positional stays
`cli_parse`) and
`test/acceptance/slack_forget_test.go`
(`TestAcceptance_ForgetChannel_ConnectorDeploymentLegacyOnly`).

## 2b. Caller resolution and the visible set

Both are in [`internal/core`](../../internal/core/caller_resolution.go)
and run only at steps 5 and 6 of the refusal order (§2a), so only for
a non-admin declaration in an enforced connector deployment with
`visibility.yaml` present. Caller-scoped status runs the same
resolution, and in disabled mode too, where it only reports the
identity (§9).

### Acceptance

A declaration is an accepted caller only when all of these hold,
judged on the declared value bytewise (no normalisation, no name
lookup):

- it is a well-formed poster ID
  ([`internal/ident`](../../internal/ident)'s rules);
- its instance is configured in `connectors.yaml`, enabled or not;
- the poster is known (it has a poster record);
- the poster is not gone. An unknown gone flag counts as not gone;
- the poster's bot flag is true, or its ID is listed in
  `human_callers`. An unknown bot flag counts as not a bot.

Anything else gets the one step 5 refusal. Resolution reports only
accepted or not, and nothing tells the causes apart. It is evaluated
on every request and never cached, so a poster record that changes
(a bot that becomes gone, a bot flag that becomes known) applies on
the next request. Grants, denies and memberships play no part in it:
a grant never makes an unknown, gone or refused poster an accepted
caller, and a poster that is a member of nothing is still accepted.

### The visible set

An accepted caller proceeds under one restricted decision whose
conversations are its fresh current memberships, plus its grants,
minus its denies:

- **Fresh current memberships.** A conversation counts when the
  poster's membership row is current and the conversation's last
  successful membership snapshot is fresh. A row is current when the
  last applied report lists the poster, whether that report is
  complete, incomplete or partial; a former member's row is not. A
  snapshot is fresh when its age at the request is no more than
  `membership_max_age`; an age equal to the maximum counts as fresh.
  A successful report, complete or incomplete, records a new
  successful snapshot and so refreshes freshness. A failed attempt
  never does, and that includes a partial report (one the source
  produced before its read failed): it updates the rows but keeps the
  older successful snapshot time. A poster a partial report lists
  therefore counts while that older snapshot is still fresh, and a
  poster it omits is no longer current. A conversation that has never had a successful
  snapshot is never in the set. Freshness is measured on the
  deployment's clock (`Deployment.Clock`, the wall clock unless a test
  injects one). The read is `store.FreshCurrentMemberships` (or its
  read-only twin, `store.ReadOnlyRecords`): one bounded query in one
  read snapshot.
- **Grants**, whatever the snapshot's freshness, and whether or not
  the conversation is stored yet.
- **Denies**, always, removed last, so a deny wins over a membership
  and over a grant.

Each conversation becomes the key its connector items carry: the
instance name as source, the conversation's native ID as scope.
Memberships and grants count only for configured instances, so a
grant that names another source is dropped and can never reach a
legacy or corpus item carrying the same (source, scope). A deployment
whose `membership_max_age` is not positive (only a hand-built one can
carry such a value; the loader refuses it) treats no membership as
fresh; grants and denies still apply.

An empty set is the restricted-empty decision: the caller sees
nothing, never everything. A member of nothing therefore sees exactly
its grants.

### Admin-only

These reach no accepted caller, only admin (and every caller in open
or disabled mode):

- items in a conversation whose membership is unknown, has never been
  snapshotted successfully, or whose last successful snapshot is older
  than `membership_max_age`, unless a grant names the conversation;
- items with no scope, which no key matches (§1), grant or not;
- items whose (source, scope) matches no connector conversation:
  legacy Slack tail items (source `slack`, which can never be an
  instance name), testkit corpus items and any other items already in
  the database, including those whose scope equals a connector
  conversation's native ID.

### Changes over time

- **Memberships apply on the next query.** Nothing is cached, so a
  join applied by a connector cycle lets the next request see the
  conversation's older history, and a leave removes it on the next
  request.
- **Renames never change access.** Acceptance and the set are keyed by
  poster ID and conversation native ID; no name is consulted.
- **`visibility.yaml` follows its load rule** (§2a): `recall serve`
  uses the grants, denies, `human_callers` and `membership_max_age` it
  read at start; one-shot CLI commands read the file every time.

### Where the decision is built

The caller-derived decision is built in one place, the gate's steps 5
and 6 in core. Bindings only pass `core.GatedVisibility` on the
deployment they resolved, with the caller's declaration on the
request; none resolves a caller or computes a visible set. A binding
that checks the gate early (the CLI `query` and `annotate`) and the
core entry point it then calls each run the same gate, each reading
the database as it is at that moment; the binding's run only decides
whether to refuse early, and the call proceeds under core's outcome.

## 3. Check order

On every query and annotate entry point:

1. The access gate runs first
   ([§2a, The refusal order](#the-refusal-order)). On annotate,
   the admin-only check (§8) runs just before it.
2. The missing-decision check runs right after it.
3. Everything else follows. On query: request validation, cursor
   decode, the availability gate, opening the store and any data read.
   On annotate: the ingest gate, request validation, reference
   resolution and the write.

The access gate's outcome is the decision the rest of the call uses: a
gated decision is replaced by it, and a deployment option's outcome
narrows the explicit decision passed (§2). The gate runs once per entry
point: an entry point that calls another passes on the outcome as an
explicit decision, without the gate.

`QueryPageStateDir` and `AnnotateStateDir` run both checks (and
`AnnotateStateDir` its admin-only check) before they open the store, so
a refused call creates no database. Their gate reads
the database read-only (§2a).
`QueryPageStateDir` and `CheckQueryAccessStateDir` may open an existing
database after a caller refusal, only to write the refused fresh
query's `query_log` row while the query log is on; they never create
one, and read no message data. A refusing
deployment returns its access refusal whatever decision is passed. An
open decision never bypasses the access gate; it only decides which
rows a read that passed the gate may see.

The operator forget path has no access gate of its own: the admin
check on every `recall ingest …` command runs before it
([Operator commands](#operator-commands)). Its decision is checked
before argument validation and before the store is opened.

## 4. One enforcement point

Visibility is enforced in core and in store query construction, and
nowhere else. Core converts the decision at each entry point, through the one
conversion (`Visibility.StoreRestriction`), and passes the
resulting `store.ConversationRestriction` to every store call on the
read path.

Surface bindings only choose which decision to pass: the serve query
and annotate closures behind both MCP transports, the CLI `query` and
`annotate` commands, the operator forget command and the eval
`score-probe` tool. Each has one seam where the decision is chosen,
and none computes visibility. Status bindings pass a declaration
instead of a decision (below).

- **Message reads and annotate** pass `core.GatedVisibility` on the
  deployment the binding resolved: serve's start-time deployment for
  the MCP query and annotate closures, the invocation's deployment for
  the CLI `query` and `annotate`. Core takes the gate per request
  (§2a, §2b). In open mode this yields the open decision, so
  open-mode behaviour is unchanged.
- **Membership reads** (the serve membership closures behind both MCP
  transports, the CLI `poster conversations` and
  `conversation members`) pass `core.GatedVisibility` the same way, on
  serve's start-time deployment or the invocation's (§9a).
- **Status** (the serve status closure behind both MCP transports and
  the CLI `status` command) passes the caller's declaration to
  `core.Deployment.StatusAudience`, on serve's start-time deployment or
  the invocation's; core scopes the result (§9).
- **The paths open by design** pass the explicit open decision: the
  operator forget command
  (an operator command over legacy Slack items, whose declaration is
  read only for the admin check on `recall ingest …`, never for
  visibility) and `score-probe` (an operator scoring tool over a
  corpus it seeds itself, with no caller and no connector deployment).

The stdio MCP transport is a bridge that forwards tool calls to the
serve process, so it reaches the same serve closures and holds no
visibility logic. The only calls it answers itself (serve unreachable,
or a request over serve's size limit) never reach serve and return no
message data, so they bypass no read gate. Both surfaces reach the
same core entry points, as
[Surface parity](engineering-best-practices.md#surface-parity)
requires.

## 5. The store restriction

`store.ConversationRestriction` holds these invariants on every store
primitive that accepts it:

- **Zero value is unrestricted.** Non-caller paths (the workers, gap
  repair, backfill, propagate, ingest, the upgrade engine) never set it
  and read every row. Unrestricted adds no SQL text and no bind
  parameter, so their statements are unchanged.
- **Restricted-ness is explicit.** It is set by
  `store.RestrictToConversations` and never inferred from the set's
  size. A restricted value with an empty set matches nothing; it never
  means "no restriction".
- **Unscoped rows never match.** A key with an empty scope is dropped,
  and a row whose scope is NULL never matches a restricted value.
- **Core never relies on the zero value.** Every store call on a core
  read path receives the value `StoreRestriction` produced. The open
  decision converts through the explicit `store.Unrestricted`
  constructor, not by omission.

The restriction is one SQL predicate on the row's (source, scope) pair,
bound as a single parameter whatever the set size, so a large set stays
within SQLite's bind-parameter limit and the planner can use the
(source, scope) indexes.

### Restricted browse (migration 010)

Without an `--author` or `--poster` filter, a restricted browse page
and its `total_matching` cost the same whatever the size of the visible
conversations, so an enforced browse does not slow down as the corpus
grows. Author is not in the index, so with `--author` or `--poster` the
page may read a whole visible conversation and the total is the items
`COUNT(*)` (below). Migration 010
([`010_conversation_recency.sql`](../../internal/store/migrations/010_conversation_recency.sql))
adds what they read:

- **`items_by_conversation_recency`**: an index on items
  `(source, scope, timestamp DESC, id DESC)`, which is browse order
  within each conversation.
- **`item_conversation_counts`**: one row per (source, scope) that has
  at least one item with a non-NULL scope, holding that conversation's
  item count. Three triggers on items (insert, delete, and a change of
  source or scope) keep every row equal to the `COUNT(*)` of its
  conversation's items, in the same transaction as the write. A row
  whose count reaches zero is deleted, so a forgotten conversation
  leaves no row. Items with no scope belong to no conversation and are
  not counted. Only the triggers and the migration's own fill write the
  table. One rule is the application's: items are never written with
  `INSERT OR REPLACE`, whose implicit delete fires no trigger. The
  store inserts with a plain `INSERT` and deletes with `DELETE`.

010 is a forward migration and only adds: one index, one table and
three triggers. No existing table, index or trigger changes, and every
existing row keeps its bytes. It fills the counts from the items
present, so a database at an earlier version migrates with its counts
exact. Every object is created `IF NOT EXISTS`, so running it again
changes nothing. `internal/store/schema_test.go` pins the objects,
their constraints, the counts across every item write, the fill from
earlier versions and the re-run.

The restricted plan:

- **The page.** A restricted read with a page limit (in core, the
  browse page without pair predicates) picks its IDs first, in a
  subquery with the same filter, the same order (`timestamp DESC, id
  DESC`) and the same limit, then reads only those rows in that order.
  The subquery is answered from `items_by_conversation_recency` alone.
  The index is in browse order within each conversation, so SQLite
  stops reading a conversation once its next entry can no longer enter
  the page: at most k entries per visible conversation, and k rows.
- **The total.** A restricted `total_matching` with no `--after`,
  `--before`, `--author` or `--poster` filter is the sum of the visible
  conversations' rows in `item_conversation_counts`: one row per
  visible conversation, not one index entry per visible item. The table
  has the items' source and scope columns, so the same filter
  construction (source, scope and the restriction) applies to it
  unchanged. A restricted count with a time, author or poster filter
  is the items `COUNT(*)`. With pair predicates the page fetch is unbounded
  and the total is counted from its rows, so neither applies.
- **Same results.** The plan returns the same rows in the same order,
  and the same total, as the single statement over items with the
  restriction applied; only the access path differs. Unrestricted
  (open) reads issue that single statement and the items `COUNT(*)`
  unchanged. `internal/store/visibility_items_test.go` pins the page
  and the total against an independent oracle for every restriction
  shape, first-class filter and limit, before and after deletes and
  moves between conversations.

## 6. Item-leg rules

These hold on browse, lexical, semantic and hybrid:

- **Restriction before ranking.** The restriction is part of the same
  query that selects candidates: the browse list and its count share
  one filter construction; the lexical search applies it in the same
  statement as the full-text match; the semantic leg's candidate
  population (`filteredItems`) is restricted before the KNN; hybrid
  passes it to both legs, so fusion never sees an invisible item.
- **Counts are visible-only.** `k`, `max_total`, `has_more`,
  `more_beyond_budget` and `total_matching` count visible results
  only. An invisible match never takes a slot or sets a flag.
- **An empty restriction never widens.** An empty visible population
  returns nothing on every leg. In the semantic leg it short-circuits
  before any embed call or vector read. At the store, a KNN with an
  empty candidate set returns no hits and reads nothing; an
  unconstrained KNN needs the separate, explicit `Unconstrained`
  intent, which no query path sets.
- **Invisible looks nonexistent.** A filter that names an invisible
  conversation, or that selects only invisible messages, returns a page
  byte-identical to the page for a nonexistent conversation.
- **Paging and budget rules hold within the visible population.** KNN
  pages past the vector index's per-statement limit (4096) within the
  visible candidates (b.e4t). Unembedded visible candidates are dropped
  without blanking the rest (b.xtx). `max_total` at the max int
  delivers the whole visible population and ends with
  `more_beyond_budget` false (b.im2).

The operator forget path applies the restriction to its enumeration of
the channel's items, so a channel outside a restricted set behaves
exactly like a nonexistent channel: nothing is forgotten and the
high-water mark is untouched.

## 7. Chunk-leg rules

These hold on the chunkify fold (the item legs' hits folded into chunk
envelopes) and on the two direct chunk legs (chunk lexical and chunk
semantic):

- **A chunk is visible if and only if its conversation is.** The
  restriction is applied to the chunk row's own (source, scope) and,
  separately, to every item hydrated for it. A chunk's constituents
  share its conversation, so on a correct store the two agree; both
  are applied so visibility never rests on that alone.
- **Nothing from an invisible conversation is returned.** No chunk
  text, topic summary, constituent or hydrated neighbour from an
  invisible conversation reaches an envelope, on every chunk read:
  the chunkify snapshot (`ReadChunkifySnapshot`), the direct-leg
  snapshot (`ReadDirectChunkSnapshot`, whose annotations are read for
  visible items only) and the chunk-row lookup (`ChunksByIDsWithin`).
  An invisible chunk ID is absent from the lookup exactly as a
  nonexistent ID is, even when it is passed directly.
- **A corrupt store never leaks.** If a visible chunk names a
  constituent in an invisible conversation, item hydration does not
  return that item. What happens next depends on the path:
  - The chunkify fold (`chunkifySnapshot.fold`, run by `foldItemHits`)
    fails the read with the "chunk N constituent M missing from
    hydration set" error. The error carries internal row IDs only: no
    text and no conversation identifier.
  - The direct chunk legs drop the chunk silently, with no error and no
    envelope. The lexical leg does not count it against its `k` slots,
    so the next ranked hit can take the slot. The semantic leg has
    already spent one of its KNN `k` on it, so that leg returns one
    fewer chunk.
- **Restriction before ranking.** The chunk lexical leg applies the
  restriction in the same statement as the full-text match, before
  ranking and `LIMIT`. The chunk semantic leg restricts its candidate
  population (`ListChunkIDs`) before the KNN top-k, and pages past the
  vector index's per-statement limit within the visible candidates. An
  invisible chunk never takes a rank, a `LIMIT` slot or one of the
  leg's `k` slots, so the item-leg counting rules (§6) hold across both
  chunk legs. A restricted decision alone does not switch the lexical
  leg from its capped fetch to its uncapped walk; only `--author`,
  `--poster` or a `--filter` pair does.
- **Per-constituent admission.** Under a restricted decision the
  constituent filter (`store.ConstituentFilter`) is always built and
  carries the restriction, checked per constituent and ANDed with the
  author, poster set, source, scope, time and `ItemIDs` predicates.
  Under the open decision it is built only for `--author`, `--poster` or
  a `--filter` pair, and adds no SQL otherwise.
- **An empty ID set never means "no filter".** A present but empty
  `ConstituentFilter.ItemIDs` admits no chunk; the store returns
  nothing without querying. Only a nil `ItemIDs` means no ID predicate.
  The poster set (`ListFilter.Authors`) follows the same rule: present
  but empty matches nothing, and only nil means no poster predicate.
- **An empty restriction never widens.** A restricted-empty decision
  yields no chunk candidates on either leg; the semantic leg returns
  before any vector read.

`max_total` at the max int delivers the whole visible population on the
chunk legs too. The item legs' depth is counted in envelopes: they are
deepened until their hits fold into `max_total + 1` envelopes or their
visible population runs out
([retrieval-depth-and-quality-cutoff.md §1](retrieval-depth-and-quality-cutoff.md#1-why-101-today)).
They rank only visible items, so a budget of the visible envelope count
delivers every visible envelope, and a budget one short ends with
`more_beyond_budget` true (b.vwm).

## 8. Annotate

Annotate is the one message write, and it is admin only: bots are
read-only on messages (what a bot wants to remember later belongs in
Topics, a later feature). Both entry points (`Annotate`,
`AnnotateStateDir`) run the operator-command check,
`core.Deployment.AuthorizeOperator`
([Operator commands](#operator-commands)), first of all, on every
deployment the call carries (the gated decision's and the
`WithWriteDeployment` option's):

- **Open mode.** Every call proceeds; the declaration is ignored.
- **Connector deployment, enforced or disabled, or a config error.**
  Only a declaration equal to the admin secret proceeds. Every other
  call, a declared bot or human caller, no declaration or a wrong admin
  secret, gets `*core.OperatorRefusalError`, the fixed text
  `admin caller required`, and never the caller gate's texts. Disabled
  mode does not open annotate to everyone.
- **Zero or unknown deployment kind.** Fails closed with the same
  refusal.

The check reads nothing and runs before the caller gate, the ingest
gate, request validation and any store access, so a refused annotate
reads, writes and creates nothing. It carries what an operator-command
refusal carries: no declared value, no `request_id`, no `query_log` or
`invocation_log` row. MCP returns the bare text as a tool error; the CLI
prints `recall: admin caller required` and exits 1, so the two are
byte-identical apart from the prefix. The CLI `annotate` takes the check
early, after loading the admin secret and before its early caller-gate
check and its availability provider; a rejected or insecure secrets
file writes its message line ahead of the refusal. Only the bindings'
own argument checks run before the check
([First within core](#the-refusal-order)), so every caller sees their
errors: the item reference on both surfaces, the `--set key=value`
parse (no `=`, an empty key) on the CLI, and the argument decode and
schema validation on MCP. Core's payload checks, no tags and no
entries, an empty or whitespace-only tag and an empty key, run after
the check, the caller gate and the ingest gate, so outside open mode
only admin can reach them. A call that carries no deployment (an
explicit decision alone: test entry points) is not checked, as the
caller gate is not.

Admin then passes the caller gate unchanged: under a config error
step 1 refuses it, and otherwise it proceeds under the open decision.
Reads are not affected: every caller that can see an item reads and
filters its annotations.

Annotate also reads to find its target, so it takes the decision too.
On the surfaces the decision is always open (admin, or open mode); the
restriction below stays on the write path for an explicit decision.
Under a restricted or empty decision:

- **Invisible looks nonexistent.** Annotating an item outside the
  visible set, by internal ID or by (source, external ID), returns the
  same reference-form-specific typed not-found as a nonexistent item,
  with byte-identical text. The text echoes only the reference the
  caller passed.
- **The check is inside the write transaction.** The restriction is
  applied by the existence probe that opens the write transaction
  (`AttachAnnotationsWithin`), ahead of every insert, so the visibility
  check and the write see one snapshot. The external-ID resolution
  (`LookupItemByExternalIDWithin`) also applies it, before the
  transaction; the in-transaction probe re-checks for both reference
  forms, so it is the enforcement point.
- **Nothing is written.** A not-found annotate inserts no tag or entry
  row.

Under the open decision the probe and the lookup add no SQL, and every
result and error text is unchanged. The unrestricted
`AttachAnnotations` (test setup only) and `LookupItemByExternalID`
(workers, propagate, ingest) remain for non-caller paths and read every
row.

## 9. Status

Status reports service state and, in a connector deployment, the
conversations the caller may see. It is scoped by caller, in core
([`internal/core`](../../internal/core/status.go)), from the same
caller classification message reads use
([`audience.go`](../../internal/core/audience.go)). The caller-facing
shapes (JSON keys, table lines) are in
[`recall status`](../reference/surfaces.md#recall-status) and
[`recall_status`](../reference/surfaces.md#recall_status).

### Who sees what

**Open mode** is exactly the provider's status. The declaration is
ignored, no caller block or conversation row is added, and the upgrade
counts stay. Apart from the supervisor block, open-mode status is
unchanged by everything in this section.

The caller-facing tiers and fields are stated once, in
[Caller-scoped status](../reference/surfaces.md#caller-scoped-status);
this section records how they are decided in a **connector deployment**
and under a **config error**:

- **Admin is checked first.** Status compares the declaration with
  the admin secret before anything else, so admin sees every row under
  a config error or with `visibility.yaml` missing. Message reads still
  refuse admin under a config error (§2a, step 1); status never
  refuses.
- **Disabled mode.** Everyone sees every row, as everyone reads
  everything (§2a). Status still resolves a non-admin declaration, only
  to report the identity it would have in enforced mode.
- **`not_recognized` is byte-identical across causes.** A wrong admin
  secret, an unknown, gone or non-allowlisted poster, a malformed ID
  and any non-admin declaration under a config error or with
  `visibility.yaml` missing all read `not_recognized`, identical to each
  other. Status names no refusal cause.

### The caller block

- **States.** `missing`, `not_recognized`, `accepted` or `admin`;
  only `accepted` carries more.
- **An accepted caller** carries its poster ID and current name, both
  from its stored poster record (the name is null when the poster has
  none), never the declared value. Its visible-conversation count is
  exactly the number of rows shown: conversations of its visible set
  that the connector currently includes. A grant for a conversation
  that is not included, or not stored yet, adds no row and no count.
- **The zero-visible warning.** An accepted caller with no row also
  carries the fixed warning `this caller sees no conversation`. It
  carries no value from any file or declaration. It claims nothing about
  message reads: a grant for a conversation the connector no longer
  includes adds no row, yet reads can still return that conversation's
  stored messages.
- **Per-instance health carries no conversation identity**
  ([ingester.md §1j](ingester.md#health-is-durable-state)), so it is
  the same for every caller apart from its per-method request counts
  and the poster IDs behind its DM-list warning, which are admin-only
  (below). The DM-list warning itself and its bot count are
  service-level: every caller sees them, refused and undeclared callers
  and disabled mode included.

### Conversation rows

Each row is read from durable state
([ingester.md §1j](ingester.md#status-rows-are-durable-state)): one
per conversation the connector currently includes, sorted bytewise by
reference. The row read (`store.ConversationStatusRows`) takes the
caller's store restriction, the same one its message reads take
(§5): unrestricted for admin and disabled mode, the visible set for an
accepted caller, and no read at all for a refused one. A restricted
read with an empty set returns no row, never every row.

### Invariants

- **Status always answers.** No caller, mode or config state makes it
  fail or refuse. A declared non-admin whose resolution cannot
  complete (the database is unreadable) reads `not_recognized` and
  gets no rows, or every row in disabled mode, as any disabled-mode
  caller does. A failed row read gives no rows for every caller (an
  accepted caller then counts zero). Neither failure ever yields more.
- **One scoping, in core.** Bindings pass the caller's declaration and
  nothing else: MCP the request's principal header, the CLI
  `--principal` or `--principal-env`. `core.Deployment.StatusAudience`
  classifies it, resolves it against the database as it is at the call
  and reads the rows it may see; `core.Status` applies the audience. No
  binding computes scoping. MCP uses serve's start-time deployment
  (mode, admin secret and `visibility.yaml` read once at start), and
  the CLI that invocation's.
- **The same visible set as message reads.** An accepted caller's rows
  come from the visible set the gate builds for its reads (§2b), with
  freshness on the same clock.
- **Admin-only fields are selected in one place.** `withholdAdminOnly`
  in core removes them for every audience but admin and open mode:
  - the upgrade block's done and total (the block keeps
    `in_progress`, and the two keys are absent);
  - a query or ingest path reason derived from the upgrade, which
    falls back to the bare `upgrade in progress`;
  - each conversation row's `lag`;
  - each connector instance's per-method request counts
    (`request_counts`); its state, rate-limited flag and thread windows
    stay;
  - the poster IDs behind each connector instance's DM-list warning
    (`dm_list_warning.poster_ids`), because naming the bots a DM list
    leaves out would reveal that the token owner's DMs with them exist;
    the warning and its `bot_count` stay. Disabled mode, which shows
    non-admin callers every row, still withholds them.

  The per-audience key sets are `testkit/status_shapes.go`'s
  (`DMListWarningKeys`, `DMListWarningKeysAdmin` and the
  `ConnectorKeys*` sets), which the cross-surface status tests check on
  CLI and MCP.

  The zero audience (no deployment) is never read as open: it gets the
  same withholding and nothing added.
- **Count redaction covers every caller-facing text.** Status JSON,
  the status table, the query refusal (fresh and continued, every mode)
  and annotate's ingest refusal carry the upgrade done and total only
  for admin and open mode. In a connector deployment every other caller
  that reaches those refusals (an accepted caller, or any non-admin in
  disabled mode) gets the bare `upgrade in progress`. The read gate
  passes the caller's audience to the refusal, so the same
  classification decides both. A refused caller stops at the caller
  gate first and never sees an upgrade text. On annotate only admin
  gets past its admin-only check (§8), so no other caller in a
  connector deployment reaches its ingest refusal.
- **`lag`.** For admin, a row's `lag` is the status call's time minus
  the timestamp of the conversation's newest stored item, in whole
  seconds, never capped. It is null when the conversation stores
  nothing. A row's snapshot age, shown to every caller that sees the
  row, is measured the same way from its last successful snapshot. Both use the deployment's clock
  (`Deployment.Clock`), at the moment the status is built.
- **The provider's status is never mutated.** Scoping works on a copy,
  and every block it changes is replaced.

## 9a. Membership reads

The membership reads are `recall poster conversations <poster-id>` /
`recall_poster_conversations` (the conversations a poster is a current
member of) and `recall conversation members <conversation-ref>` /
`recall_conversation_members` (the current members of a conversation).
One core implementation serves both surfaces
([`internal/core`](../../internal/core/membership.go)), over the store
reads in [`internal/store`](../../internal/store/memberships_read.go).
The caller-facing shapes are in
[Conversation membership](../reference/surfaces.md#conversation-membership).

Poster records (list, get, lookup) stay open to every caller (§12).
Membership is the protected part: who is in which conversation is
answered only within the caller's visible conversations.

### Rules

- **"Can see" is the message visible set.** A caller's membership reads
  use the decision its message reads use (§2b): admin and every caller
  in open or disabled mode see every conversation; an accepted caller
  sees its fresh current memberships plus its grants minus its denies,
  with grants and denies applied identically. No other filter applies;
  in particular, connector inclusion (which governs status rows, §9)
  does not narrow a membership read.
- **A poster's conversations are intersected with the visible set.**
  Asked for any poster's conversations, an accepted caller gets only
  those in its own visible set, never the others. A conversation's
  members are listed in full when the
  caller can see the conversation.
- **Current memberships only.** A member the last applied report did
  not list is never returned; a join appears on the next read. Names,
  kinds and flags are read as they are now.
- **An unknown poster gives an empty page.** A well-formed poster ID
  with no record, and one whose conversations are all invisible, give
  the same empty page.
- **Invisible equals nonexistent.** A conversation the caller cannot
  see and a conversation that does not exist take the same store
  statement, with no existence probe, and give byte-identical empty
  pages.
- **Malformed input is a validation error.** A poster ID or
  conversation reference that is not well-formed is rejected before any
  read; the error echoes only the caller's input.
- **The restriction applies before pagination.** The caller's store
  restriction (§5) is in each read's WHERE, so an invisible membership
  never enters a page, a `LIMIT`, `has_more` or `more_beyond_budget`. A
  restricted read with an empty set returns nothing. Pages are keyset
  ordered, bytewise: a poster's conversations by conversation
  reference, a conversation's members by poster ID.
- **Cursors carry no visibility** (§11). A membership cursor holds the
  positional, `k`, `max_total`, the delivered count and the keyset
  position, bound to its operation (`poster_conversations` or
  `conversation_members`); every other operation's cursor is rejected,
  in both directions. A resumed page is answered under the decision of
  the call that presents the cursor.
- **The refusal order is the message-read order.** As for `query`,
  each binding first rejects a malformed request through core's exposed
  membership validation (a missing or malformed poster ID or
  conversation reference, cursor exclusivity, the `k` and `max_total`
  bounds), stamped `cli_validation` on the CLI and `mcp_handler` on
  MCP, before core's gate runs. An undeclared caller sending a
  malformed ID therefore gets the validation error, not
  `caller identity missing`. For a well-formed request, inside core,
  the caller gate ([§2a, The refusal order](#the-refusal-order)) runs
  first, with the same steps and texts: a config error refuses every
  caller, admin included; a connector deployment without
  `visibility.yaml` refuses every non-admin caller; nothing declared
  gives `caller identity missing`; a declaration that is not an
  accepted caller gives `caller not recognized`. Then come the
  missing-decision check (§3), core's own request validation, cursor
  decode and the read. The state-directory entry points
  (`PosterConversationsStateDir`, `ConversationMembersStateDir`) open
  the store only after all of these pass, so a refused or invalid call
  creates nothing.
- **Served whenever the database is readable.** No availability gate
  applies: the embedder, chunker, tail, connectors and an upgrade do
  not affect them. They write no `query_log` row and carry no
  `request_id`.

## 10. Error text

No caller-reachable error on a read path, annotate or the forget path
carries message-derived data (item text, metadata, author) or the
source or scope of a conversation the caller cannot see. An error may
echo caller input (such as the reference in annotate's not-found) only
where its text is identical for an invisible and a nonexistent item.

Every error constructed or wrapped on the query, chunk, annotate,
status and forget paths in core, store and serve was audited against
this rule, and none breaks it:

- the access refusals are fixed config or caller texts, the same for
  every resolution cause, and annotate's admin-only refusal is the fixed
  `admin caller required`;
- a caller-resolution read failure wraps the store error under a fixed
  prefix and never carries the declared value;
- the fail-closed error is fixed text and does not wrap them;
- validation and cursor errors echo only caller input;
- not-found texts are built from the caller's reference, never from a
  row;
- the chunkify hydration error (§7) carries internal row IDs of a
  visible chunk only, and is the same for a missing and an invisible
  constituent;
- store errors are fixed texts or wrap the operation name and an
  underlying error, never row data.

The upgrade done and total counts are message-derived. The query
refusal and annotate's ingest refusal carry them only for admin and
open mode; every other caller in a connector deployment gets the bare
`upgrade in progress`, as in status (§9), or, on annotate,
`admin caller required` (§8).

## 11. Cursors

Cursors carry no visibility (SR-12.5). A decision holds no caller
identity and is never serialised: `Visibility.MarshalJSON` always
returns an error. A resumed page is evaluated under the decision passed
with that call, whoever presents the cursor.

A poster-filtered chain freezes its resolved poster set in the cursor
(the normalized query's matched posters). That set comes from the open
poster records, not from any decision, so it carries no visibility
either: every page filters by it under the presenter's decision.

## 12. Inventory

### Paths that take a decision

| Path | Where enforced | State |
|------|----------------|-------|
| `QueryPage` / `QueryPageStateDir`, browse total (`browseNoPairsTotal` → `store.CountItems`) | `ListFilter.Conversations` in the count's WHERE | Enforced |
| `Query` → `browseQueryWithTotal` → `ListItems` | `ListFilter.Conversations` in the list's WHERE, before LIMIT | Enforced |
| Lexical (`lexicalLeg.rank` → `LexicalSearch` / `LexicalSearchAny`) | Same statement as the full-text match | Enforced |
| Semantic (`newSemanticLeg` → `filteredItems` → `ListItems`, then `semanticLeg.rank` → `SemanticSearch` → `KNNSearch`) | Candidate population in `ListItems`; empty candidates never unconstrained in `KNNSearch` | Enforced |
| Hybrid (`hybridLegs`: both legs, deepened together by `foldItemHits`) | Both legs, as above | Enforced |
| Poster filter (`--poster` / `poster`): the resolved set as `ListFilter.Authors` on every leg above and in `ConstituentFilter` | The same WHERE, statement and candidate population as each leg, ANDed with the restriction | Enforced |
| Posters on hits (`attachHitPosters` → `store.ItemAuthorsAtIngest`, then `store.PosterCurrentNames`) | The constituents' authors and names at ingest in one statement under the caller's restriction; current names from the open poster records | Enforced |
| Chunkify (`foldItemHits` → `readChunkifySnapshot` → `ReadChunkifySnapshot`) | Chunk lookup on the chunk's (source, scope); item hydration on each item's | Enforced |
| Chunk lexical leg (`chunkConstituentFilter`, `appendChunkLexicalHits` → `LexicalSearchChunks` → `ChunksByIDsWithin` → `ReadDirectChunkSnapshot`) | Same statement as the full-text match, before `LIMIT`; per constituent in `ConstituentFilter`; every hydration read | Enforced |
| Chunk semantic leg (`appendChunkSemanticHits` → `ListChunkIDs` → `SemanticSearchChunks` → `ChunksByIDsWithin` → `ReadDirectChunkSnapshot`) | Candidate population in `ListChunkIDs`, before the KNN top-k; per constituent in `ConstituentFilter`; every hydration read | Enforced |
| `Annotate` / `AnnotateStateDir` → `resolveItemRef` → `LookupItemByExternalIDWithin`, then `AttachAnnotationsWithin` | Existence probe inside the write transaction; external-ID lookup in the same statement; behind the admin-only check (§8) | Enforced; admin only in a connector deployment or under a config error |
| `Status` conversation rows (`Deployment.StatusAudience` → `store.ConversationStatusRows`) | The caller's store restriction in the row read's WHERE; no read for a refused caller | Enforced |
| `Status` admin-only fields (upgrade done and total, counted upgrade reasons, row `lag`, connector `request_counts`, DM-list warning `poster_ids`) | `withholdAdminOnly` in `core.Status`, for every audience but admin and open mode | Enforced |
| Poster conversations (`PosterConversations` / `PosterConversationsStateDir` → `store.ListPosterConversations`) | The caller's store restriction on the conversation's (instance, native ID) in the read's WHERE, before the keyset `LIMIT` | Enforced |
| Conversation members (`ConversationMembers` / `ConversationMembersStateDir` → `store.ListConversationMembers`) | The same restriction in the member read's WHERE, before the keyset `LIMIT`; one statement for invisible and nonexistent, no existence probe | Enforced |
| Query and annotate refusal texts, upgrade counts | The read gate's audience, passed to the availability and ingest refusals | Enforced |
| MCP query and annotate (serve closures, both transports) and CLI `query`, `annotate` | Pass `GatedVisibility`; in a connector deployment core takes the caller-derived decision per request (§2b), after annotate's admin-only check (§8) | Enforced in core |
| MCP `recall_poster_conversations`, `recall_conversation_members` (serve closures, both transports) and CLI `poster conversations`, `conversation members` | Pass `GatedVisibility`; core takes the caller-derived decision per request (§9a) | Enforced in core |
| MCP status (serve closure, both transports) and CLI `status` | Pass the caller's declaration; core builds the audience per request (§9) | Enforced in core |
| Operator forget (`recall ingest slack forget` → `serve.ForgetSlackChannel` → `ListItemIdentifiersBySourceScopeWithin`) | Enumeration WHERE, behind the admin check on every `recall ingest …` command ([Operator commands](#operator-commands)) | Enforced; admin only in a connector deployment or under a config error, then the command passes open |
| Eval `score-probe` (`core.Query`) | Passes open | Enforced in core |

The stdio MCP bridge reaches the same serve closures (§4).

Posters on hits run once per query entry point (`Query` and
`QueryPage`, on the returned page only), after every leg above has
produced the finished envelopes. An envelope's `names_at_ingest` come
only from its delivered constituents: `store.ItemAuthorsAtIngest` reads
each constituent's author and its name at ingest under the caller's
restriction, so an item the caller cannot see contributes nothing.
`current_name` comes from the open poster records through
`store.PosterCurrentNames`, which reads poster records, never messages;
it reveals nothing beyond the poster reads below. No other
message-derived data is read. An envelope with no poster author
carries no `posters` field. Open mode has no poster records (only
connector ingest creates them, and a configured connector sets the
latch), so open-mode output is byte-identical (SR-17); so are
legacy-only envelopes in a connector deployment.

### Paths that deliberately take no decision

These paths are not caller reads, or return no message-derived data, so
they take no decision and read through the unrestricted zero value:

- the workers (embed, chunk), gap repair, backfill, propagate, ingest
  and the upgrade engine;
- the connector cycle's `ConnectorCore` and `ConnectorInstance`
  operations;
- the deployment evaluation (`LoadDeploymentConfig`,
  `ResolveDeployment`, `ResolveDeploymentStateDir` and
  `ResolveDeploymentStateDirReadOnly`) and the read-only instance-data
  probe (`InstanceDataStateDir`);
- the enforcement latch reads;
- the caller gate's own reads at steps 5 and 6 (`store.GetPoster` and
  `store.FreshCurrentMemberships`, or `store.WithReadOnlyRecords`),
  which read poster and membership records, never messages;
- status connector health;
- `store.ItemExistsByID`, whose only callers are tests;
- `store.ChunksByIDs`, `store.ChunksForItems` and `store.ItemsByIDs`,
  whose only callers are tests (the query path uses
  `ChunksByIDsWithin` and the two restricted snapshot readers);
- the write-only `query_log` and `invocation_log` tables, which no
  read path returns;
- poster-filter resolution (`ResolvePosterFilter` → `store.GetPoster`,
  then `store.LookupNamesExact`), which runs after the caller gate on a
  fresh query only and reads poster records, never messages. Its result,
  a page's `matched_posters`, depends only on the poster records, so
  every caller state gets the same list, and a poster can be listed
  even when the caller sees none of its messages; that reveals nothing
  beyond the open poster records. The messages the set selects are
  restricted by the caller's decision like any filter (the poster-filter
  row above);
- the poster reads (`PosterList` / `PosterListStateDir`, `PosterGet` /
  `PosterGetStateDir` and `PosterLookup` / `PosterLookupStateDir`, behind
  `recall poster list|get|lookup` and `recall_poster_list|get|lookup`),
  which return no message-derived data and are
  open to every caller by design: they take no caller and no decision (see
  [Poster records](../reference/surfaces.md#poster-records)). The
  membership reads beside them take a decision (§9a).

## 13. How it is verified

- **`internal/core/visibility_test.go`** holds the read path ×
  decision table: every path above under the open, restricted and
  empty decisions, and the missing decision's fail-closed place in the
  check order, on the item legs, the chunk legs and annotate, plus
  status under every audience built with no store. It pins visible-only
  counts, invisible equal to nonexistent (pages, not-found errors and
  texts), the check order, nothing written on a refused or not-found
  annotate, the admin-only withholding with open mode byte-identical,
  error text free of message data, KNN past 4096 and `max_total`
  at the max int under restriction, and, on the chunk legs, a
  `max_total` of the visible envelope count and of one short of it
  (b.vwm).
  `TestVisibility_CoversEverySR124Path` maps SR-12.4 items 1–13 to
  their coverage; item 13, the membership reads, maps to
  `internal/core/membership_test.go`,
  `internal/core/caller_visibility_test.go`,
  `internal/store/memberships_read_test.go` and
  `test/acceptance/visibility_matrix_test.go`. It fails if a core path
  (items 1–10) names no table group, if a path elsewhere (items 11–13)
  names no existing test file, or if a table group serves no item.
- **§9a** is pinned by `internal/core/membership_test.go`
  (`TestMembershipReads_*`: each operation's content and scope under
  explicit decisions, unknown, invisible and nonexistent inputs giving
  byte-identical empty pages, pagination and budget, validation, and
  the missing decision failing closed), the membership rows of
  `internal/core/caller_visibility_test.go` (every caller state, both
  entry points of each operation),
  `internal/core/access_test.go` and
  `internal/core/access_precedence_test.go` (the refusal order on the
  membership entry points), `internal/store/memberships_read_test.go`
  (the empty-set restriction and invisible equal to nonexistent at the
  store), `test/acceptance/poster_surface_parity_test.go`
  (`TestPosterSurfaceParity_Membership*`: both surfaces equivalent, and
  membership served while the embedder and chunker are down and an
  upgrade runs) and
  `test/acceptance/cross_surface_cursor_test.go` (operation binding of
  the membership cursors against every other operation, both
  directions).
- **§9** is pinned by `internal/core/status_scoping_test.go` (the
  caller-by-state table over the JSONL fixture: every deployment state
  with and without an upgrade, times every caller class, checking the
  caller block, which rows and whether they carry `lag`, and the
  upgrade counts; admin row columns against durable state, `lag` and
  snapshot age on an injected clock, uncapped; a failed row read giving
  no rows), `internal/store/conversation_status_test.go` (the row
  read's restriction), `internal/core/upgrade_refusal_redaction_test.go`
  (refusal-text redaction per audience and under combined gates),
  `test/acceptance/cross_surface_status_test.go` (every caller in every
  deployment state on both surfaces: tier shapes and rows, a wrong
  admin secret identical to an unknown ID, no fixture conversation in a
  refused output, and rows from durable state equal while serve runs
  and after it stops) and
  `test/acceptance/status_upgrade_redaction_test.go` (no non-admin
  status, query or annotate output carries the seeded counts, enforced
  and disabled).
- **`internal/store/visibility_items_test.go`** and
  **`internal/store/visibility_chunks_test.go`** pin the store
  restriction on each primitive: the zero value unrestricted, empty
  never widening, restriction before `LIMIT` and KNN, the constituent
  filter, the snapshot readers, and the annotate probe and external-ID
  lookup, including that the probe shares the write transaction.
- **`internal/serve/forget_visibility_test.go`** pins the operator
  forget path.
- **§8's admin-only check** is pinned by
  `internal/core/operator_test.go` (`TestAnnotateAdminOnly_ByMode`:
  every mode, way of carrying the deployment and declaration, a declared
  bot included, through both entry points: only admin writes outside
  open mode, and under a config error admin gets the gate's config
  refusal), `internal/core/access_test.go`
  (`TestAccessGate_RefusalTable`: outside open mode an undeclared
  annotate by either reference form gets the admin-only refusal ahead
  of the caller gate and of a closed ingest gate, writing and logging
  nothing; `TestAccessGate_RunsBeforeEverythingElse`: the refusal ahead
  of request validation and opening the store),
  `internal/core/upgrade_refusal_redaction_test.go` (a non-admin's
  annotate in a connector deployment, alone or under combined gates,
  gets the admin-only refusal ahead of the ingest gate, never its
  reason, upgrade or not), `internal/core/access_precedence_test.go`
  (`TestCallerGate_EveryEntryPointPassesTheDeclaration`: a wrong
  secret's annotate gets the admin-only refusal, with and without
  `visibility.yaml`; `TestCallerGate_NotRecognizedBeforeAvailability`
  pins the caller gate ahead of availability on the read entry points
  only, and on annotate's two entry points runs just the control,
  admin passing the admin-only check and the caller gate to the closed
  ingest gate's refusal), and on both surfaces by
  `test/acceptance/annotate_admin_only_test.go`
  (`TestAnnotateAdminOnly_BotRefusedAdminWritesBotStillFilters`: an
  accepted bot's annotate by internal ID refused with the same bytes on
  CLI and MCP and nothing written; admin, as setup, annotating an item
  the bot can read and one it cannot; the bot's tag filter then
  returning only the item it can read and admin's both, with equivalent
  pages on both surfaces), `test/acceptance/caller_refusal_test.go`,
  `test/acceptance/connector_deployment_refusal_test.go`,
  `test/acceptance/mcp_stdio_test.go`, `test/acceptance/slack_dm_test.go`
  and the visibility matrix below.
- **§2a** is pinned by `internal/config/visibility_test.go` (the
  path helper, defaults, every invalid class, problem precedence and
  the cross-file rule), `internal/core/deployment_test.go` and
  `internal/core/access_precedence_test.go` (modes, config-error
  precedence and the refusal order in every state), and
  `test/acceptance/visibility_config_test.go` (disabled mode, serve's
  load-once rule against the CLI's per-invocation read, status
  content, and open mode byte-identical with an absent, empty or
  `enforce: false` file). `internal/core/access_precedence_test.go`
  also holds every resolution sub-cause of step 5.
- **§2b** is pinned by `internal/core/caller_visibility_test.go`, the
  read path × caller state table: every core message read path and
  annotate, through both of its entry points, under the gated decision,
  for every caller state of the testkit caller roster in an enforced
  deployment and in every other deployment state, with the admin-only
  populations present; outside open mode every annotate but admin's gets
  the admin-only refusal and writes nothing. It also pins that a zero
  deployment, gated or as an option, refuses every call, and that an
  option only narrows.
  `internal/store/fresh_memberships_test.go` pins the fresh-membership
  read and its read-only twin: each snapshot state, the age boundary,
  partial reports, no caching across an applied change, and a missing
  or pre-connector database read as empty and left untouched.
- **`test/acceptance/visibility_matrix_test.go`** is the hermetic
  visibility matrix (SR-18.6): a JSONL-only connector deployment with
  no network, served by the real `recall serve` and read through the
  real CLI and MCP, built by the testkit matrix harness
  (`testkit/visibility_matrix_harness.go`). Its paths are browse,
  lexical (chunk leg and item leg), semantic, hybrid (both chunk legs),
  pagination and cursor replay, browse `total_matching`, `has_more` and
  `more_beyond_budget`, annotate by internal and by external ID, and the
  error texts, each on both surfaces. Its assertion families: every
  caller state of the caller roster reaches exactly its visible set on
  every path (§2b), and the counts count only that set; the lexical
  item leg is read with each item-leg token and with each
  conversation's token on its own, and a caller reaches exactly that
  conversation's visible items; unscoped, a member's lexical read of
  its conversation's token reaches that conversation and a
  non-member's page is empty, byte-identical (apart from `request_id`)
  to the page for a token no item carries; admin's annotate by both
  forms writes, and every other caller's gets exactly
  `admin caller required` on both surfaces, the same bytes for a target
  it sees, one it does not and a nonexistent reference, with nothing
  written (§8); refused callers get the fixed text on both surfaces,
  with no `request_id` or declared value, and a wrong admin secret is
  byte-identical to an unknown poster ID (§10); a replayed cursor
  returns only the presenter's visible results (§11), and a cursor
  issued by one operation is rejected by every
  other; a ranked replay reaches some of those results, except a
  hybrid one, which may legitimately be empty: hybrid fuses ranks over
  the presenter's visible results only, so they can all score above a
  wider issuer's cursor position, and a leak would show as the
  issuer's later results; a join, leave, rename or gone bot takes
  effect on the next query (§2b); a missing `visibility.yaml` refuses
  non-admin message reads while admin, poster reads and status keep
  working, an invalid config stops serve from starting and the CLI
  refuses message reads with the same bytes for every caller (admin, an
  accepted bot, nothing declared, an unrecognized ID, the wrong secret),
  and annotate with the config error for admin and
  `admin caller required` for every other caller, while poster reads and
  status keep working (§2a),
  and the refused `query_log` rows follow the query-log switch; a JSONL
  record with `:` in an ID, appended with the harness's
  `AppendMalformedRecord`, is refused as a malformed source with its
  line in status, none of its content reaches the store or any caller
  (admin included), and `RepairSource` restores the prepared source
  before the next case; and no declared value or secret reaches
  `query_log`, `invocation_log` or the serve log. The membership reads
  (§9a) and the status rows (§9) are two more legs of every roster row.
  Membership: every fixture poster's conversations and every
  conversation's members are exactly the caller's scope (admin every
  current membership, an accepted caller only the overlap with its
  visible set, a zero-visible caller nothing); poster conversations
  walked at `k=1` on alternating surfaces never count an invisible
  entry in `has_more`, and a budget of exactly the visible count ends
  with `more_beyond_budget` false; a conversation the caller cannot see
  gives a members page byte-identical, on both surfaces, to a
  nonexistent conversation's; refused callers get the fixed text on
  fresh reads and on an admin-issued cursor, a wrong secret
  byte-identical to an unknown ID; joins, leaves, renames and a gone bot
  show on the next read; a replayed membership cursor reaches only the
  presenter's entries; and the missing-`visibility.yaml` and
  invalid-config cases refuse membership reads as they refuse message
  reads, admin's included under an invalid config. Status: the caller
  block's state, poster and visible-conversation count equal to the row
  count, the zero-visible warning exactly at 0, rows exactly the visible
  conversations (admin: every included one), `lag` on admin's rows only,
  the same on both surfaces. `TestVisibilityMatrix_DisabledMode_MembershipReads`
  pins that in disabled mode every caller reads every membership on both
  surfaces.
- **`test/acceptance/poster_filter_test.go`**:
  `TestPosterFilterSurfaces`' visibility subtest pins the poster filter
  under enforced visibility on both surfaces: callers with different
  visible sets each reach only their visible messages of the selected
  poster, with byte-identical `matched_posters`.
- **Posters on hits** are pinned by
  `internal/core/hit_posters_visibility_test.go`:
  `TestHitPosters_RestrictedCallerSeesOnlyVisiblePosters` runs the gated
  decision over an enforced deployment and pins that a restricted
  caller's `posters` never list an author or a name at ingest from a
  conversation it cannot see. `internal/store/hit_posters_test.go` pins
  the two store reads: the restriction on `ItemAuthorsAtIngest` (a
  restricted or missing ID is omitted, and a restriction naming no
  conversation admits nothing), the name at ingest read from the
  ingest record rather than the current name, duplicate IDs, inputs
  beyond the bind limit, known, unknown and nameless posters in
  `PosterCurrentNames`, and no query on empty input.
- **`internal/core/open_visibility_sites_test.go`** holds
  `TestOpenVisibility_ProductionSites`, a source audit of the module
  that pins every production reference to `core.OpenVisibility`: the
  caller classification (`classifySteps`), the operator forget command, the eval score probe
  and testkit's re-export. A new production site fails it until it is
  listed with its reason.
- The open-mode acceptance tests (`test/acceptance`: cross-surface
  parity, MCP annotate and status) pin that the surfaces are unchanged
  in open mode.
- **Overhead target (SR-20 as amended in Epic 13).** In each query
  mode (browse, lexical, semantic, hybrid), an accepted caller's p95
  in enforced mode is at most max(1.2 × open p95, open p95 + 1 ms),
  the open p95 taken on the same corpus: at least 50,000 messages in
  at least 50 conversations, with the caller a member of 10. The 1 ms
  term is there because open browse is sub-millisecond: a pure ratio
  would measure only the fixed cost of the caller gate and the
  restricted page (§5). It is measured in process at core, over one
  store handle: the explicit open decision against the accepted
  caller's full path (the gate, caller resolution, the visible set and
  the restricted query), with each query text embedded once, live, and
  shared by both arms. The corpus is the connector shape of the seeded
  generator (`test/perf/backlog`): connector conversations, bot
  posters, complete membership snapshots and synthetic vectors at the
  live model's dimension. `testkit/release_visibility_perf.go` is the
  one home of the bound (`VisibilityOverheadMaxRatio`,
  `VisibilityOverheadAllowance`, `VisibilityOverheadBound`) and holds
  the measurement. Only the release-tagged `TestVisibilityOverheadPerf`
  (`test/acceptance/visibility_overhead_perf_test.go`) asserts it: it
  computes each mode's bound from SR-20's literals (1.2 and 1 ms),
  checks testkit's bound and verdicts against it, and fails on any mode
  over it. It runs only through `make release-validate`. Results are recorded
  in the ticket, not in the repository.
