# Secrets file and admin

recall keeps every secret value in one file of its own, the secrets file.
It holds the admin secret: the value that lets the operator read every
message, annotate and see every conversation in status in a
[connector deployment](connectors.md#a-connector-deployment-is-permanent),
where every other caller sees only what [`visibility.yaml`](visibility.md)
allows and cannot annotate. It also holds each
[Slack Reader's](setup.md#3-the-slack-connector) bot token under its Reader
Key, listed in the instance's `readers`. Writing the file is an
[operator-only step](setup.md#operator-only-steps). The engineering rules
are in
[engineering best practices — Secrets](../architecture/engineering-best-practices.md#secrets).

Never provision a recall secret through a platform or pod-wide secrets store
that injects values into process environments: that puts the value in the
environment of every program, shell and agent on the host. The secrets file
is the only place a recall secret lives.

## Secrets file location

- `$XDG_CONFIG_HOME/recall/secrets.env`
- `~/.config/recall/secrets.env` when `XDG_CONFIG_HOME` is unset or empty

`RECALL_SECRETS_FILE`, when set and non-empty, names another path (never a
secret). Prefer the default: supervised serve sees the variable only from
the [start command's environment](supervisor-operations.md#start-command-environment),
so one set only in your shell makes the CLI and serve read different files.
If you use it, set it identically for the start command, the autostart
entry and your CLI commands.

The file must be:

- outside every repository and git work tree (if your config directory is
  itself in a git work tree, use `RECALL_SECRETS_FILE` for a path outside
  it), and outside the state directory. For this check, a directory at or
  above the file's directory marks a git work tree when it holds a `.git`
  file or a `.git` directory with a `HEAD` entry. An empty or HEAD-less
  `.git` directory is ignored only when the `HEAD` lookup confirms that
  entry is missing; any other lookup error refuses the file. A `.git` file
  counts regardless of its contents or target;
- a regular file, not a symlink;
- owned by the user that runs recall;
- mode 0600 (no group or other permission bit).

A file that breaks any of these is not loaded at all
([`rejected`](#secrets-file-states)).

## Secrets file format

One entry per line, `KEY=value`. Blank lines and lines starting with `#` are
ignored. Spaces and tabs around the key and the value are trimmed; the value
is otherwise taken verbatim (quotes are part of it, and a `#` after the `=`
is not a comment), but must be valid UTF-8 with no control character other
than tab. A key is an ASCII letter or `_` followed by letters, digits and
`_`, and may appear only once. A line that breaks these rules makes the file
[`rejected`](#secrets-file-states). The admin secret's key is
`admin_secret`; each Reader Key holds that Reader's bot token. Well-formed
keys recall does not use are ignored, so a mistyped key reads as no admin
secret, or as a missing Reader token (see
[Reader states](availability.md#reader-states)).

## Writing the file

**Operator-only.** Create the file empty with mode 0600, then append the
admin secret, generated as 32 random bytes in URL-safe base64 without
padding. Run these in bash, as the user that runs recall:

```
f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
mkdir -p "$(dirname "$f")"
( umask 077 && : >> "$f" )
chmod 600 "$f"
printf 'admin_secret=%s\n' "$(openssl rand -base64 32 | tr '+/' '-_' | tr -d '=')" >> "$f"
```

The value is never displayed, on a command line or in shell history. Run
the last line once: a second `admin_secret` line makes the file `rejected`.
Plain `openssl rand -base64 32` output fails the strength rule (at least 43
characters, all from the URL-safe base64 alphabet, and no
`<instance>:<native-id>` shape) and reads `insecure`; the command above
always meets it. Check the file without reading it; the state line appears
only in a connector deployment:

```
ls -l "$f"
recall status --state-dir <serve.state_dir>
```

`ls -l` shows `-rw-------` and your user; status shows
`admin secret: present`. Then restart serve so it reads the file
(`recall supervise restart serve`; see
[When a change takes effect](#when-a-change-takes-effect)). Some platforms
reset file permissions on reboot: check the mode again after every reboot,
and `chmod 600 "$f"` if needed.

Add or replace Reader tokens with the
[no-echo token-writing steps](setup.md#step-2-install-the-app-and-store-the-token).

## Who reads it

- `recall serve`, at start, in a connector deployment, and again each time a
  Reader authenticates: it rereads that Reader Key with every file-load
  check in [Secrets file location](#secrets-file-location) and
  [Secrets file format](#secrets-file-format).
- `recall query`, `recall fetch`, `recall annotate`, `recall status`,
  `recall poster conversations`, `recall conversation members` and every
  `recall topic` command, on every invocation, in a connector deployment or
  under a [config problem](connectors.md#invalid-or-missing-file).
- `recall secrets check-exposure`, the one documented exception, in any
  deployment (see [Secrets-exposure check](#secrets-exposure-check)).

Nothing reads it in open mode. `recall poster list`, `recall poster get`,
`recall poster lookup`, `recall mcp-stdio` and `recall supervise` never read
it, and the supervisor never opens it: it passes only `XDG_CONFIG_HOME` and
`RECALL_SECRETS_FILE` to serve, so serve finds the same file (see
[Child environments](supervisor-config.md#child-environments)).

## Secrets file states

`recall status` reports the admin secret's state as `admin secret: <state>`
(`admin_secret.state` in JSON), never the value. `recall status` shows the
file as the CLI reads it now; `recall_status` shows what serve read at its
start.

| State | Meaning | Fix |
|-------|---------|-----|
| `absent` | No file, no `admin_secret` key, or an empty value. Admin is disabled. | [Write the file](#writing-the-file). If you expected `present`, check the path (`RECALL_SECRETS_FILE`) and the key's spelling. |
| `rejected` | The file failed a check below and none of it is used. Admin is disabled. | Fix the named problem. |
| `insecure` | The admin secret fails the strength rule. Admin is disabled. | Replace it with a generated one ([Rotating](#rotating-or-removing-the-admin-secret)). |
| `present` | The admin secret passes. Admin is enabled. | — |

`rejected` and `insecure` are not errors: the command keeps running with
admin disabled and writes one line to stderr, which names the file and the
problem and never a value or its length. serve writes the same line, with
the prefix `recall serve:`, to its log (`serve.log` under the supervisor). A
rejected file:

```
recall: secrets file "<path>" not loaded: <problem>
recall: secrets file "<path>" not loaded: line <n>: <problem>
```

| `<problem>` | Fix |
|-------------|-----|
| `not a regular file (a symlink, directory or other special file is never loaded)` | Replace it with a regular file at that path. |
| `not owned by the user running recall` | Recreate it as the user that runs recall. |
| `group or other permission bits are set (run chmod 600 on it)` | `chmod 600` on it. |
| `it lies inside the state directory (move it outside)` | Move it; use the default location. |
| `it lies inside a git work tree (.git file or .git directory with HEAD at or above its directory; move it outside every repository)` | Move it outside every directory holding a `.git` file or a `.git` directory with a `HEAD` entry. |
| `it cannot be read` | Make it readable by its owner. |
| `the line is not blank, a comment or KEY=value with a valid key` (with `line <n>`); also a value with a control character or invalid UTF-8 | Fix that line without printing the file; it is usually a stray or wrapped line. Rewriting the file as in [Writing the file](#writing-the-file) also fixes it. |
| `the line repeats a key of an earlier line` (with `line <n>`) | Keep one line per key. |

An insecure secret:

```
recall: admin is disabled: the admin secret in the secrets file is insecure; it must be at least 43 characters, all from the URL-safe base64 alphabet (A-Z, a-z, 0-9, '-', '_')
```

After fixing a rejection or replacing an insecure secret,
[restart serve](#when-a-change-takes-effect).

## When a change takes effect

serve reads the admin secret once, at start. A new, rotated or removed admin
secret, and a fixed mode or owner, reach MCP (`recall_query`,
`recall_annotate`, `recall_status`) only after
`recall supervise restart serve`. The one-shot CLI commands read the file on
their next invocation, the same rule as for
[`connectors.yaml`](connectors.md#the-restart-rule). Revoking a leaked admin
secret therefore takes both steps: rotate it, then restart serve; until the
restart, MCP still accepts the old value.

An accepted Reader token stays in use until Slack refuses it or serve
restarts. Editing the secrets file alone does not replace it. After Slack
refuses the token, the next due authentication retry rereads that Reader
Key with every file-load check, so a replacement can take effect without a
restart. To switch from a token Slack still accepts, restart serve.
See [Reader states](availability.md#reader-states) for retry timing and
failure checks.

## Rotating or removing the admin secret

**Operator-only.** Write a new file beside the old one with every other line
kept and a fresh admin secret, then move it into place:

```
f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
rm -f "$f.new"
( umask 077
  { grep -v -E '^[[:space:]]*admin_secret[[:space:]]*=' "$f" || true
    printf 'admin_secret=%s\n' "$(openssl rand -base64 32 | tr '+/' '-_' | tr -d '=')"
  } > "$f.new" ) && mv "$f.new" "$f"
recall supervise restart serve
```

To remove the admin secret, run the same commands without the `printf`
line. The `rm -f` matters: a leftover `secrets.env.new` would keep its old
mode. Then confirm the state with `recall status` as above.

## Admin through the CLI

To act as admin through the CLI, load the secret into a variable that
exists only for one command, then name that variable with `--principal-env`:

```
f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
ADMIN_CALLER="$(sed -n 's/^admin_secret=//p' "$f")" \
  recall query "release status" --principal-env ADMIN_CALLER --state-dir <serve.state_dir>
```

`ADMIN_CALLER` is any name you choose, set only in that one process. The
same form works for `recall fetch`, `recall annotate`, `recall status`, the
membership reads and every `recall topic` command, where admin names the bot
it acts for with
`--owner` (every command except `owners`):

```
f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
ADMIN_CALLER="$(sed -n 's/^admin_secret=//p' "$f")" \
  recall topic usage --principal-env ADMIN_CALLER --owner work:U0EXAMPLE01 --state-dir <serve.state_dir>
```

Never give the admin secret with `--principal`: a command line is visible to
every process on the host (`ps`). Do not mistype the flag either: an unknown
flag such as a single-dash `-principal=<value>` is echoed in the error
message and recorded unredacted in
[`invocation_log`](query-log.md#the-invocation-log--evidence-contract). Do
not `export` the secret in a shell startup file, and never print it.

A wrong value is treated exactly like any unknown caller; nothing says
whether it resembled the admin secret. What it gets depends on the command:

- `recall query`, `recall fetch`, `recall poster conversations` and
  `recall conversation members` refuse it with `caller not recognized` in an
  enforced connector deployment with `visibility.yaml` present.
- `recall annotate` refuses it with `admin caller required`.
- `recall status` never refuses; it shows `caller: not_recognized`.
- `recall topic usage` refuses it with `accepted caller identity required`,
  in every deployment state.

If a correct value is refused, check that status shows
`admin secret: present`.

## Optional admin MCP entry

An MCP client can attach as admin through the stdio bridge, with the
variable's name, never its value, in the entry:

```json
{
  "mcpServers": {
    "recall-admin": {
      "command": "recall",
      "args": ["mcp-stdio", "--mcp-port", "7318", "--principal-env", "ADMIN_CALLER"]
    }
  }
}
```

The client must launch the bridge with `ADMIN_CALLER` set, so the secret is
readable by every tool and shell that agent runs. Set one up only by hand,
for a session you would trust with your own access, and rotate the secret
if its environment may have leaked. Agents never set up an admin entry.

## Secrets-exposure check

**Operator-only.** `recall secrets check-exposure` searches recall's own
logs, its `query_log`, `query_results`, `topic_query_log` and
`invocation_log` tables, status output on both surfaces (undeclared and as
admin), and the command line and environment of the respawn loop, the
supervisor and each child for every non-empty value in the secrets file, and
prints only a count per location. It reads the secrets file itself, the one
exception to the [reader list](#who-reads-it). The full matching, location
and output contract is in the
[surface reference](../reference/operator-commands.md#recall-secrets-check-exposure-cli-only-operator-only).

Run it with recall running under the supervisor, so every location can be
searched, with the same environment as your other recall commands:

```
recall secrets check-exposure
```

It prints one line per location, `<location>: <count>` or
`<location>: not searched (<reason>)`, and nothing else; it never prints a
value. It writes nothing (SQLite may create the database's empty `-wal` and
`-shm` files when serve is not running). Pass `--state-dir` only when the
state directory is not `serve.state_dir`.

- **Pass:** every location searched and every count `0`; exit 0.
- **A location `not searched`:** exit 1. The reason says what was missing,
  such as `admin is not enabled: the admin secret is absent or insecure` or
  `the recorded process is not running`. Fix it (start the supervisor, make
  the admin secret `present`) and run the check again.
- **A count above `0`:** exit 1. A secret is exposed in that location.
  Rotate it at once
  ([Rotating or removing the admin secret](#rotating-or-removing-the-admin-secret),
  including the serve restart), then find how it got there from the
  location, never by reading or printing a log. Delete only rotated
  `<name>.log.<n>` files; empty an active `<name>.log` in place with
  `: > <file>`, never delete it (a running process keeps writing to the
  deleted file). Run the check again to confirm the new secret is not
  exposed.
- **The secrets file cannot be used:** one line on stderr ending
  `; nothing searched`, exit 1, nothing searched. Fix the file
  ([Secrets file states](#secrets-file-states)).

Record the counts in the rollout notes, never in the repo. Agents never run
the check against the live secrets file.
