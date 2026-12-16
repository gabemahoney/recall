# `visibility.yaml` and bot onboarding

In a [connector deployment](connectors.md#a-connector-deployment-is-permanent),
`visibility.yaml` decides what each declared caller can read, and each bot
declares itself through its own MCP entry. Visibility prevents inadvertent
cross-bot visibility; it is
[not a defence against a hostile bot](../reference/connector-deployments.md#visibility-is-not-a-defence-against-a-hostile-bot).
The engineering rules are in the
[read-path-visibility-modes.md, `visibility.yaml`](../architecture/read-path-visibility-modes.md#visibilityyaml).

## What a declared bot sees

A declared bot sees only the conversations its poster is currently a member
of, plus its grants, minus its denies. Membership comes from the source:
each connector cycle reports who is in each conversation, and a join or a
leave applies on the next message read, including a
[fetch continuation](../reference/fetch.md#pieces-and-continuation). A
conversation whose membership is stale (not refreshed within `membership_max_age`) or was never reported, items
with no conversation, and items that belong to no connector conversation
(such as items with source `slack` that an older database may still hold)
are admin-only. Admin reads every stored message in every instance,
regardless of membership, including Readers' DMs with people other than the
owner. Renaming a poster or a conversation never changes what anyone sees.

[Poster records are not private](../reference/connector-deployments.md#poster-records-are-not-private):
anyone who can reach recall can enumerate poster identities and name
history, including a person whose only contact is a DM with a Reader.
The membership, grant, deny and staleness rules above still govern ordinary
callers' message reads.

## Location

`visibility.yaml` sits at the root of the state directory (`serve.state_dir`
under the supervisor), beside `connectors.yaml`. Install writes an empty one
before any connector exists and never recreates a missing one
([Empty `visibility.yaml`](install.md#empty-visibilityyaml)).

## Keys and defaults

Every key is optional. An empty file is valid and means every default:
enforced, with no grants, denies or human callers, and a `15m`
`membership_max_age`.

| Key | Value | Default |
|-----|-------|---------|
| `enforce` | `true` or `false`. `false` is [disabled mode](#disabled-mode). | `true` |
| `grants` | Poster ID → list of conversation references the poster may also see. | None |
| `denies` | Poster ID → list of conversation references the poster never sees. | None |
| `human_callers` | List of poster IDs of humans accepted as callers. | None |
| `membership_max_age` | Go duration string, positive. A membership report older than this is stale. | `15m` |

A poster ID is `<instance>:<native-id>`, such as `work:U0EXAMPLE01`; a
conversation reference is `<instance>:<conversation-id>`, such as
`work:C0EXAMPLE01`. Any other key is refused.

```yaml
membership_max_age: 15m
human_callers:
  - work:U0EXAMPLE03
grants:
  work:U0EXAMPLE01:
    - work:C0EXAMPLE02
denies:
  work:U0EXAMPLE01:
    - work:C0EXAMPLE03
```

Here bot `work:U0EXAMPLE01` sees the conversations it is a member of, plus
`work:C0EXAMPLE02` whether or not it is a member, and never
`work:C0EXAMPLE03`. The human poster `work:U0EXAMPLE03` may declare itself
as a caller and sees the conversations it is a member of.

## Human callers, grants and denies

- **`human_callers`.** Only bots are accepted as callers by default. List a
  human's poster ID here when that person queries recall under their own
  identity. A caller that is neither a bot nor listed is refused with
  `caller not recognized`.
- **`grants`.** Give a bot a conversation it is not a member of, for
  example a channel whose content it needs but which it should not join. A
  grant applies however old the conversation's membership report is.
- **`denies`.** Hide a conversation from a bot that is a member of it. A
  deny wins over both membership and a grant.

A grant never makes a poster a caller: an unknown, gone or refused poster
stays refused whatever it is granted, and a grant never reaches items that
belong to no conversation.

A declared poster is accepted only when its ID is well formed, its instance
is configured in `connectors.yaml`, recall has a record of it (the connector
has reported it), it is not gone, and it is a bot or is listed in
`human_callers`.

## `membership_max_age` and the cross-file rule

A conversation's membership counts only while its last successful
membership report is no older than `membership_max_age`. Each connector
cycle refreshes it, so `cycle_interval` in `connectors.yaml` must be less
than `membership_max_age` (`2m` and `15m` by default). The rule holds in
every mode, open mode included. A pair that breaks it is a config problem
with the effects of an [invalid file](#invalid-or-deleted-file); the line
names both files and both keys, and never a value:

```
recall: connectors config "<state-dir>/connectors.yaml" and visibility config "<state-dir>/visibility.yaml" invalid together: cycle_interval not less than membership_max_age (connectors.yaml key cycle_interval; visibility.yaml key membership_max_age, line 1)
```

When an instance stops reporting (its source is down or its cycles fail),
its conversations become admin-only once their last report is older than
`membership_max_age`, and visible again after the next successful cycle.

## Disabled mode

`enforce: false` turns enforcement off in a connector deployment: every
caller sees everything, as admin does, though `recall annotate` still runs
only as admin. Every `recall serve` start (prefix `recall serve:`) and every
query, fetch, poster read and membership read (prefix `recall:`) warns on
stderr:

```
recall: visibility enforcement is disabled (enforce: false in visibility.yaml): every caller sees everything
```

Status carries the warning in its output instead
(`recall status --state-dir <serve.state_dir>`):

```
mode: disabled
mode warning: visibility enforcement is disabled (enforce: false in visibility.yaml): every caller sees everything
admin secret: present
```

To turn enforcement back on, remove `enforce: false`, restart serve, and
check for `mode: enforced` with no `mode warning:` line. In open mode
`enforce: false` changes nothing.

## Invalid or deleted file

An invalid `visibility.yaml` (an unknown key, a malformed poster ID or
conversation reference, a malformed or non-positive duration, or a value of
the wrong shape) is a config problem, exactly like an
[invalid `connectors.yaml`](connectors.md#invalid-or-missing-file):

- `recall serve` refuses to start, prints one line on stderr and exits 1:

  ```
  recall: visibility config "<state-dir>/visibility.yaml" invalid: malformed poster ID (key grants, line 2)
  ```

- `recall query`, `recall fetch` and the membership reads fail with the same
  text, for every caller, admin included; `recall annotate` fails with it for admin
  and with `admin caller required` for every other caller. An invalid file
  that says `enforce: false` is never disabled mode.
- `recall status` and the poster reads keep working; status shows
  `mode: undetermined` and the problem as a `config problem:` line.

The line never echoes a value. Fix the file, then restart serve.

Deleting `visibility.yaml` never widens access: every non-admin message and
membership read is refused with `visibility config missing`, while admin
and the poster reads keep working. Status shows:

```
mode: enforced
config problem: visibility config missing
```

Restore the file (an empty one selects the [defaults](#keys-and-defaults)),
then run `recall supervise restart serve`.

## Applying a change

Restart serve after every edit
([the restart rule](connectors.md#the-restart-rule)); one-shot CLI commands
apply it on their next invocation. Membership changes apply on the next
message read, including a fetch continuation, without a restart.

## Bot onboarding

Each bot gets its own recall MCP entry, which declares its poster ID; recall
never reads another program's config. The steps use the bot poster ID
`work:U0EXAMPLE01`.

### Step 1: find the bot's poster ID

List the bot posters recall knows:

```
recall poster list --bot --source work --include-gone=false
```

```
ID                CURRENT NAME  BOT   GONE
work:U0EXAMPLE01  Example Bot   true  false

--- (no more results)
```

Take the poster ID from this list only, never from a name or another
program's files; a bot not listed yet has not been reported by a cycle. The
operator approves each pairing before any entry is written (an
[operator-only step](setup.md#operator-only-steps)).

### Step 2: the entry

The entry launches the stdio bridge, `recall mcp-stdio`, with the bot's
declaration. Use one of two forms:

- **Literal**, `--principal <instance>:<native-id>`:

  ```json
  {
    "mcpServers": {
      "recall": {
        "command": "recall",
        "args": ["mcp-stdio", "--mcp-port", "7318", "--principal", "work:U0EXAMPLE01"]
      }
    }
  }
  ```

- **By variable**, `--principal-env <variable>`, where the program that
  starts the bot's sessions sets the variable to the bot's poster ID:

  ```json
  {
    "mcpServers": {
      "recall": {
        "command": "recall",
        "args": ["mcp-stdio", "--mcp-port", "7318", "--principal-env", "CALLER_ID"]
      }
    }
  }
  ```

  `CALLER_ID` is any name you choose; an unset or empty variable declares
  nothing.

The flag semantics are in
[Caller declaration](../reference/surfaces.md#caller-declaration) and
[`recall mcp-stdio`](../reference/mcp.md#recall-mcp-stdio). `--mcp-port`
must equal serve's port (to confirm it, see the
[MCP attach check](health-checks.md#mcp-attach-check)).

### Step 3: write the entry in a per-bot scope

- **One scope per bot.** A shared or user-wide entry gives every bot the same
  identity, the cross-bot leak visibility exists to prevent. Only
  `--scope local` qualifies, and only when no other bot's sessions start in
  that directory; `--scope user` is user-wide and `--scope project` writes a
  shared file into the bot's working directory.
- **No scope, no entry.** A bot for which no such scope exists gets no
  entry; tell the operator.
- **Back up first.** Copy the MCP client's config file that holds the
  scope, with its mode, before writing:
  `cp -p <client-config> <client-config>.bak`. That is `~/.claude.json`, or
  `.claude.json` in the bot's `CLAUDE_CONFIG_DIR` when its sessions use one;
  then set that `CLAUDE_CONFIG_DIR` on each `claude` command below.
- **Config-only commands.** Write the entry with the MCP client's
  config-only commands, which start no session, for example
  `claude mcp add --scope local recall -- recall mcp-stdio --mcp-port 7318 --principal work:U0EXAMPLE01`
  run in the bot's own directory.
- **Read back.** `claude mcp get recall` in the bot's directory shows the
  entry and its scope, and `claude mcp get recall` in a neutral directory
  (one no bot uses) must show no entry, or one without a literal
  `--principal`, since only shared and user-wide entries appear there.
- **Single-server commands only in a bot's directory.** The only commands
  run in a bot's directory are `claude mcp add` and `claude mcp get recall`.
  Never run `claude mcp list` there: it starts every server it lists to
  check its health.

### Step 4: restart the bot

The operator restarts the bot so its sessions load the new entry (an
[operator-only step](setup.md#operator-only-steps)). After the restart, run
`claude mcp get recall` in the bot's directory again to confirm the entry is
still there: a live bot session also writes the MCP client's config.

This is the only restart the entry needs. Serve restarts and reboots need no
bot restart or reconnect
([Bots across serve restarts and reboots](supervisor-operations.md#bots-across-serve-restarts-and-reboots)).

### Step 5: verify from a neutral directory

Never open a session in a bot's working directory: it can displace the
bot's live session. Verify from a neutral directory, with
`--strict-mcp-config`, and a config that declares the bot's poster ID:

```
D=<absolute path of a new, empty directory>
mkdir "$D"
cat > "$D/recall-verify.json" <<'EOF'
{"mcpServers":{"recall":{"command":"recall","args":["mcp-stdio","--mcp-port","7318","--principal","work:U0EXAMPLE01"]}}}
EOF
(cd "$D" && claude -p "Call recall_query with text '<a token from one of the bot's conversations>' and intent 'onboarding check', then list the scope of every hit." \
   --strict-mcp-config --mcp-config "$D/recall-verify.json" \
   --allowedTools mcp__recall__recall_query < /dev/null)
rm "$D/recall-verify.json"
rmdir "$D"
```

The prompt placement and `/dev/null` stdin are as in the
[MCP attach check](health-checks.md#mcp-attach-check). A correct result
shows hits only from conversations the bot is a member of (plus its grants). Content known to exist only in a conversation the bot is
not in returns nothing. The same check with `--principal` removed from the
config shows the other side: `recall_query` returns
`caller identity missing`, while `recall_poster_list` still works (for this
variant, add `mcp__recall__recall_poster_list` to `--allowedTools`).

The CLI gives the same answer without a session:

```
recall query "<token>" --mode lexical --principal work:U0EXAMPLE01 --state-dir <serve.state_dir>
```
