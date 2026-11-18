# Read-path visibility: deployment modes and the refusal order

The detail of
[read-path-visibility.md §2a](read-path-visibility.md#2a-deployment-modes-the-latch-and-the-refusal-order):
what decides a state directory's mode, and the gate every message read,
membership read and annotate passes before it gets a visibility decision.
The caller-facing gate, refusal texts and disabled-mode warning are in
[connector-deployments.md](../reference/connector-deployments.md); the
operator how-to for `visibility.yaml` is in
[visibility.md](../operator/visibility.md).

## The evaluation

One evaluation in [`internal/core`](../../internal/core/deployment.go)
(`core.LoadDeploymentConfig`, then one of the resolvers) decides the mode
from four inputs: `connectors.yaml` (through the
[ingester.md §1h](ingester.md#1h-connector-configuration) loader
and its instance-data probe), `visibility.yaml`, the cross-file rule and the
enforcement latch. Nothing else, environment variables and Slack
credentials included, is an input. `recall serve` evaluates once, at start;
one-shot `query`, `fetch`, `annotate`, `status`, membership reads and poster
reads evaluate on every invocation.

## The modes

- **Open:** no instance is configured and the latch is unset. Every surface
  behaves exactly as it does without connectors: no refusal, no extra status
  output, and evaluating writes nothing. An absent, empty or `enforce: false`
  `visibility.yaml` changes nothing.
- **Connector deployment:** an instance is configured, enabled or not, or the
  latch is set. `visibility.yaml` decides only its mode, never whether the
  directory is one:
  - **Enforced** unless a present, valid file says `enforce: false`; a
    missing file is enforced
    ([below](#invalid-or-missing-config-never-widens-access)).
  - **Disabled:** every read proceeds, declared or not, through the explicit
    open decision. Annotate stays admin only
    ([read-path-visibility.md §8](read-path-visibility.md#8-annotate)). Status
    carries the fixed warning in-band (`mode_warnings`), so stdout, `--json`
    and MCP results stay identical across surfaces; where the stderr line is
    written is in
    [connector-deployments.md, Disabled mode](../reference/connector-deployments.md#disabled-mode).

Legacy Slack items (source `slack`) never make a directory a connector
deployment.

## `visibility.yaml`

Keys, defaults and an example are in
[visibility.md, Keys and defaults](../operator/visibility.md#keys-and-defaults).

- **One path helper.** The file sits at the state-directory root.
  `config.VisibilityConfigPath` is the only place its path is spelled; the
  loader, error text and testkit resolve it through that helper. Poster IDs
  and references are checked by [`internal/ident`](../../internal/ident)'s
  rules and nowhere else.
- **Empty is every default; absent is told apart.** A file holding only
  whitespace, comments or null is valid and means every default; a key given
  with no value under `grants`, `denies` or `human_callers` is none. An
  absent file yields the same defaults but `VisibilityConfig.Present` is
  false: in a connector deployment that is the "visibility config missing"
  condition.
- **Install writes the empty file only before any connector exists.** The
  hidden `recall install visibility-config` never touches a present file and
  writes the empty one only when `core.ClassifyInstallStateDir` says the
  directory is not a connector deployment. That classification is
  `ResolveDeploymentStateDirReadOnly`'s answer, with no second latch read, so
  it never creates or migrates the database. A connector deployment, or a
  state that cannot be established, gets a warning and no file, so a deleted
  file is never silently recreated
  ([install.md, Empty `visibility.yaml`](../operator/install.md#empty-visibilityyaml)).
- **Invalid classes, in precedence order.** Decoding is strict. The file is
  invalid when it cannot be read, is not one YAML document or repeats a key (a
  poster listed twice under `grants` included), has an unknown root key, has a
  value of the wrong shape, has an empty value (`enforce` or
  `membership_max_age` with no value, a `grants` or `denies` entry with no
  list, or an empty list item), has a malformed poster ID or conversation
  reference, or has a `membership_max_age` that is not a positive Go duration.
- **Errors never echo a value.** One problem is reported, chosen as
  `connectors.yaml`'s are
  ([ingester-serve.md, Config errors never echo a value](ingester-serve.md#config-errors-never-echo-a-value)):
  the highest-precedence kind, then the earliest position.
  `config.FormatVisibilityConfigError` builds its one line,
  `visibility config "<path>" invalid: <problem>`, then
  ` (key <key>, line <n>)` with whichever apply. The key is a root schema key,
  never one the operator typed, so not even a poster ID appears. Shared kinds
  use `connectors.yaml`'s codes and texts; its own are `malformed_poster_id`
  and `malformed_conversation_ref`.
- **Load rule.** `recall serve` loads the file once, at start, and nothing
  re-reads, stats or watches it, so an edit or deletion never changes a
  running serve and deleting it cannot open anything to serve's callers. A
  one-shot CLI command reads it on every invocation.
- **The latch is not its business.** `visibility.yaml` never sets or clears
  the latch.

## The cross-file rule

The effective `cycle_interval` in `connectors.yaml` must be less than the
effective `membership_max_age` in `visibility.yaml`. Membership is refreshed
once per cycle
([ingester.md §1d](ingester.md#1d-the-generic-connector-core)),
so a cycle at or above the max age would let a healthy instance's membership
go stale between two refreshes.

- **It needs both files**, so neither loader applies it.
  `config.CheckConfigPair` is the one place it lives, run after both files
  are valid on their own.
- **It applies in every mode and with either file absent,** which then
  contributes its default (`cycle_interval` `2m`, `membership_max_age`
  `15m`; the defaults satisfy it). A
  `membership_max_age` of `2m` or less with `cycle_interval` unset breaks it
  even in open mode.
- **A breaking pair is a config error** with exactly an invalid file's
  effects. `config.FormatConfigPairError` builds its line, naming both files
  and both keys and never either duration: `connectors config "<path>" and
  visibility config "<path>" invalid together: cycle_interval not less than
  membership_max_age (connectors.yaml key cycle_interval, line <n>;
  visibility.yaml key membership_max_age, line <n>)`, each line left out when
  its key is unset. Status code: `cycle_not_below_membership_max_age`.

## The latch

The latch is its own table (migration 009). A writable recall process that
evaluates a valid configuration whose `connectors.yaml` declares at least one
instance sets it: serve at start, and one-shot `query`, `fetch`, `annotate`, `status`
and the membership reads on every invocation. Setting it again changes
nothing; its time is the first set. The poster reads' disabled-mode check, the
CLI admin gate ([below](#the-admin-check)) and the secrets-exposure check
evaluate read-only and never set it.

Writable invocations retain their existing initialization, migration and latch
behavior. Supported CLI reads fall back on permission or read-only-filesystem
errors. This path creates and migrates nothing and requires an already-set
latch for a valid connector declaration. Its command scope and prerequisites
are in [State directory](../operator/setup.md#1-state-directory).

The shared read-only DSN selects the
[read-only WAL VFS wrapper](../../internal/store/readonly_vfs.go). The pinned
driver lacks SQLite's retry of a denied read-write WAL open as read-only; the
wrapper supplies it for permission and read-only-filesystem errors, retaining
the driver's locks and shared memory. It never uses immutable mode.

The latch is never cleared: removing `connectors.yaml`, or every instance,
never returns the directory to open mode. A config error never sets it. A
missing database, or one older than migration 009, reads as unset, opened
read-only, with nothing created.

## Invalid or missing config never widens access

A config error is an invalid `connectors.yaml`, a missing one while the
database holds instance data
([ingester-serve.md, Instance names are permanent](ingester-serve.md#instance-names-are-permanent)),
an invalid `visibility.yaml`, or a pair that breaks the cross-file rule.
Several at once report one, in that order. A config error applies in every
mode: the mode is undetermined, never open or disabled (an invalid file that
says `enforce: false` included). Serve refuses to start; CLI `query`, `fetch` and the
membership reads refuse every caller, admin included, at step 1 (annotate
refuses every non-admin earlier, at its admin-only check); poster reads keep
working and status reports the problem
([visibility.md, Invalid or deleted file](../operator/visibility.md#invalid-or-deleted-file)).
Serve refuses before anything is written: no invocation-log row and the
database unchanged (a read-only probe may leave empty `-wal`/`-shm` files).
Its `topics.yaml` check runs right after but is not part of this gate: an
invalid `topics.yaml` is never a config error here and status never reports
it ([topics-bindings.md §7](topics-bindings.md#7-the-cli-binding)). Status
still fails if the database probe itself fails.

A **missing `visibility.yaml` in a connector deployment** is not a config
error: the configuration is valid, the mode is enforced, admin proceeds and
step 3 refuses every other read with `visibility config missing`.

Serve fixes its mode at start: an edit, a deletion or a latch set by another
process takes effect at its next start. So serve's `recall_status` reports the
start-time state, and only the CLI reports `undetermined` or a
`visibility.yaml` deleted while serve runs. Which status fields appear in
which mode is in
[status.md, Connector deployment status](../reference/status.md#connector-deployment-status).

## The refusal order

Every message read (`query` in every mode, and `fetch`, fresh and continued),
every membership read and every `annotate` passes one gate first. Query and
annotate then have availability gates; membership and fetch do not
([fetch sequence](read-path-visibility.md#9b-fetch)). An `annotate` passes its
admin-only check just before it, so outside open mode only admin reaches the
gate. The gate is in
[`internal/core`](../../internal/core/access.go): the entry points take it
from a gated decision through `accessDecision`, the single enforcement point,
and `Deployment.CallerVisibilityStateDir` exposes it, over the database
opened read-only, to a binding that must refuse before it builds anything
else. `classifySteps` runs steps 1 to 4 on the caller's declaration
(`core.CallerDeclaration`, see
[engineering-best-practices.md, Recorded deviation: caller declaration](engineering-best-practices.md#recorded-deviation-caller-declaration)).
The first step that applies decides:

1. **Config error:** the problem's one formatter line, for every caller,
   admin included.
2. **Admin:** in an enforced connector deployment whose admin secret is
   `present`
   ([secrets.md, Secrets file states](../operator/secrets.md#secrets-file-states)),
   a declaration equal to it proceeds as admin. This compare runs before any
   other caller check.
3. **Visibility config missing:** every other call, declared or not, is
   refused with `visibility config missing`.
4. **Nothing declared:** `caller identity missing`.
5. **Not an accepted caller:** `caller not recognized`, whatever the cause, a
   wrong admin secret included.
6. **Accepted caller:** proceeds under its visible set, which may be empty.

Steps 5 and 6 are `resolveAudience`, the one place a non-admin declaration is
judged ([read-path-visibility.md §2b](read-path-visibility.md#2b-caller-resolution-and-the-visible-set)),
and the seam where an authentication check of the claim would go. In open
mode the gate yields the open decision, ignores the declaration and reads no
secrets file. In disabled mode only step 1 applies, so every call proceeds
under the open decision. A zero or unknown deployment kind fails closed.

**What the gate reads.** Steps 1 to 4 read nothing: they are a function of
the resolved deployment (with its loaded admin secret and `visibility.yaml`)
and the declaration. Steps 5 and 6 read the poster record and its fresh
current memberships on every run, with nothing cached. The state-directory
entry points and the CLI's early checks read the database read-only, and only
when a declaration reaches step 5: a refusal never creates, migrates or writes
a database through caller resolution, and a missing or pre-connector
database reads as empty. Writable deployment evaluation can still set the latch,
and binding rejections can write `invocation_log`; these are outside the
fetch-owned path. A failed read is not a refusal: it fails the call closed
with an error prefixed `core: caller resolution` that never carries the
declared value.

**A stdio MCP bridge with no declaration** starts normally and sends none, so
in an enforced deployment with valid config and `visibility.yaml` present
every query, fetch and membership read it forwards stops at step 4, every
annotate at its admin-only check, and poster reads still work.

**Admin invariants:**

- **Constant-time compare.** `adminSecretMatches` hashes the secret and the
  declaration to SHA-256 and compares the digests with
  `subtle.ConstantTimeCompare`, with no early length check; neither value nor
  digest leaves the function.
- **A wrong secret is an unknown ID.** It goes on to step 3, 4 or 5 as with
  admin disabled, so every surface's bytes and exit code match an unknown
  ID's. No refusal text mentions admin.
- **No well-known admin name.** Admin is recognised only by the secret value,
  and is disabled unless its state is `present`.
- **Admin reads through the explicit open decision.** The gate never widens a
  decision.
- **Where the secret is read.** The CLI uses that invocation's secrets-file
  read; MCP uses serve's start-time read.

**What a refusal carries** (fixed text, its renderings, and which refusals
write a `query_log` row) is in
[connector-deployments.md, Caller refusals](../reference/connector-deployments.md#caller-refusals).
A logged refusal's row has a new, never-rendered request id, `k` as requested
or its default, and the effective mode (the requested one when invalid). It
opens an existing database to write the row and never creates one
(`core.CheckQueryAccessStateDir`).

**First.** The gate runs before the availability gate, any embedder call,
annotate's ingest gate, cursor decode and any message read; the CLI `query`
runs it before building its availability provider. A cursor issued in open
mode is refused once the directory becomes an enforced connector deployment.

**First within core.** The bindings check a request's shape before calling
core (stamped `cli_validation` or `mcp_handler`), ahead of the gate and of
annotate's admin-only check, whoever the caller is: an undeclared malformed
request gets the validation error, and no disabled-mode warning. Annotate's
payload checks are core's and run after its admin-only check, the gate and the
ingest gate.

## The admin check

`core.Deployment.AuthorizeOperator`
([`internal/core`](../../internal/core/operator.go)) decides whether a caller
may take an admin-only action. Annotate is the only shipped one: core runs it
on both surfaces, and the CLI `annotate` binding runs it again before its
early gate check.

- **Open mode:** every call proceeds; the declaration is ignored and no
  secrets file is read.
- **Connector deployment, enforced or disabled, or a config error:** only a
  declaration equal to a `present` admin secret proceeds. Every other call
  gets `*core.OperatorRefusalError`, the fixed `admin caller required`, which
  never echoes the value or says why it did not match. Disabled mode does not
  open it. Under a config error admin passes it, and step 1 then refuses.
- **Zero or unknown deployment kind:** the same refusal.

The check reads nothing: the binding resolves the deployment and loads its
admin secret first, and an unloaded secret means admin disabled. A refusal is
not an invocation-log rejection.

The CLI admin gate (`cmd/recall/admingate.go`) applies the check to whole
command subtrees: `installAdminGate` wraps every runnable command that carries
`recall/requires-admin` or sits under one, so `requireOperatorAdmin` runs
before its body. No registered command carries the annotation, and no
non-root persistent pre-run hook may be used.
