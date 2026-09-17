# recall

`recall` is a local semantic-search service. `recall serve` runs the resident
process that hosts the REST and MCP surfaces and drives the ingest workers.

This README currently documents only what E13 introduces: the Slack Socket
Mode tail's operator setup. Broader service documentation is assembled in
E16.

## Slack Socket Mode tail

`recall serve` optionally tails a Slack workspace over Socket Mode. The tail
is off unless credentials are supplied; when it is on it observes public
channel and private group history read-only and never writes back to Slack.

### Required tokens

Socket Mode uses two distinct Slack credentials. Both are required for the
tail; supplying one without the other is a startup error.

| Purpose                            | Token type          | Prefix   | Env var                    |
| ---------------------------------- | ------------------- | -------- | -------------------------- |
| Open the Socket Mode WebSocket     | App-level token     | `xapp-`  | `RECALL_SLACK_APP_TOKEN`   |
| Web API calls off the tail         | Bot token           | `xoxb-`  | `RECALL_SLACK_BOT_TOKEN`   |

The app-level token must carry the `connections:write` scope. The bot token
carries the scopes declared in `slack-app-manifest.yml`.

### Startup behaviour

- **Neither var set** — the tail is disabled and `recall serve` runs
  without it. This preserves the "serve up without Slack" contract for
  deployments that use only the E12 backfill path (or no Slack at all).
- **Either var set** — the tail is treated as intentional. Both values
  must be present and carry the expected prefix; otherwise `recall serve`
  exits non-zero with a message naming the offending env var. A partially
  configured tail is refused rather than silently dropped.

Note: `RECALL_SLACK_BOT_TOKEN` (the Socket Mode tail) is a distinct env
key from `RECALL_SLACK_TOKEN` (the slackdump-driven cold-start backfill).
The two ingest paths take their bot token from separate variables so
either can be configured independently.

### Provisioning the Slack app

The canonical app definition lives in
[`slack-app-manifest.yml`](slack-app-manifest.yml) at the repo root. Create
the app in Slack from that manifest — it declares the bot scopes, the
`message.channels` / `message.groups` event subscriptions, and the Socket
Mode flag. After the app is created, generate an app-level token with
`connections:write` (this scope is not expressible in the manifest schema
and must be added out-of-band), install the app to the workspace, and
supply the resulting `xapp-…` and `xoxb-…` values through the env vars
above.

### What is not ingested

Direct messages and group DMs (MPDMs) are never ingested. The manifest
deliberately omits `im:*` and `mpim:*` scopes and the corresponding event
subscriptions, so DM / group-DM content is unreachable by construction —
not merely filtered downstream.
