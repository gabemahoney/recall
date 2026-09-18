# recall

`recall` is a local semantic-search service. `recall serve` runs the resident
process that hosts the REST and MCP surfaces and drives the ingest workers.

## Docs

| Document | Contents |
|----------|----------|
| [docs/operator/setup.md](docs/operator/setup.md) | Supported ingest surfaces; state directory, `model_config.yaml`, TEI and llama-server sidecars, Slack app provisioning (Socket Mode tokens, `slack-app-manifest.yml`), slackdump auth, channel disallow list, starting `recall serve`, release validation |
| [docs/reference/surfaces.md](docs/reference/surfaces.md) | All CLI commands, MCP tools, and REST endpoints; cursor contract; `max_total` cap; recency bias; filter grammar; shared pagination contract |
| [docs/operator/upgrade-and-availability.md](docs/operator/upgrade-and-availability.md) | Model-upgrade runbook (edit `model_config.yaml`, restart, resume-after-interrupt); availability-state semantics; SR-8 failure matrix |
| [docs/architecture/ingester.md](docs/architecture/ingester.md) | Ingester interface contract; Slack Socket Mode tail; gap-repair algorithm; health signals |

## Release validation

After initial deploy, after every upgrade, and before any release:

```
make release-validate
```

Probes TEI and llama-server (fails fast within ~10 s if either is
unreachable), builds the `recall` binary, then runs the release-tagged
acceptance suite. Exit code zero means every release-tagged test passed.
See [docs/operator/setup.md §10](docs/operator/setup.md#10-release-validation)
for endpoint-override flags and observed runtimes.

## Slack Socket Mode tail

For full provisioning steps, see
[docs/operator/setup.md §6 — Slack app provisioning](docs/operator/setup.md#6-slack-app-provisioning).

## Suggested recency half-lives

> **These values are advisory only.** The `recall` service never applies
> recency bias automatically. Decay is applied only when the caller
> explicitly passes `--half-life-days` (CLI) or `half_life_days` (MCP /
> REST). No per-source value is ever read or injected by the service
> itself.

| Source | Suggested starting half-life | Rationale |
|--------|------------------------------|-----------|
| Slack (active workspace) | 14 days | Most actionable signal is in the past two weeks; month-old conversations still matter and reach a quarter-weight at 28 days |
| Slack (quieter / archival workspace) | 60 days | Lower message volume means older threads remain relevant longer |

**How to choose a value:** a half-life of N days means a message from N
days ago scores at half the weight of an equally-similar message from
today. Use a shorter half-life when recency matters most (e.g., "what are
we working on right now?") and a longer one when historical coverage is
important. Omit the parameter entirely to disable recency bias and rank
purely by similarity.
