# recall — local search service

## Key rule

CLI and MCP are co-equal surfaces (MCP over both stdio and Streamable HTTP), with identical signatures and semantics for every capability. Consumers are LLM agents, through a skill.

## Documentation Locations

- **Engineering best practices**: docs/architecture/engineering-best-practices.md
- **Internal architecture docs**: docs/architecture/
- **Read-path visibility (the decision every core message read takes, and where it is enforced)**: docs/architecture/read-path-visibility.md; deployment modes, `visibility.yaml`, the latch and the refusal order are in read-path-visibility-modes.md beside it
- **Name matching (how name queries are scored and posters ranked, and the tuning rule)**: docs/architecture/name-matching.md
- **Ingester (the connector contract, the generic connector core, posters and membership, connectors in serve, the JSONL and Slack connectors, the upgrade window)**: docs/architecture/ingester.md, the section index; the detail is in ingester-chunk-worker.md, ingester-persistence.md, ingester-core.md, ingester-posters-jsonl.md, ingester-serve.md, ingester-slack.md, ingester-slack-history.md and ingester-decisions.md beside it
- **Model upgrade (serve's startup routing on the embedding model, the upgrade engine's lifecycle, crash safety and invariants)**: docs/architecture/model-upgrade.md
- **Semantic search switch and Catch-Up (config readers, off startup and workers, capped progress and lifecycle)**: docs/architecture/semantic-search.md
- **Supervisor (`recall supervise` and its children, the respawn loop and start command, install assets, sidecar device placement)**: docs/architecture/supervisor.md
- **Topics (the Topic caller classification, admin targeting, the error tiers and catalogue, the usage read, the add and staged writes with the owner lease, storage and isolation, liveness, the key pipeline, the row budget and read bounds, batch spacing)**: docs/architecture/topics.md, the section index; the detail is in topics-callers.md, topics-bindings.md, topics-staged-writes.md, topics-storage.md, topics-embedding.md, topics-bounds.md, topics-reads.md, topics-remove-cleanup.md, topics-search.md, topics-keys-merge.md and topics-embedder-gate.md beside it
- **Customer-facing docs**: README.md, docs/operator/, docs/reference/surfaces.md (the entry point: surface parity and its exceptions, the CLI's global flags and caller declaration, the supervisor block, and a map of the other reference files)
- **Operator docs, by topic** (docs/operator/; setup.md is the entry point and maps the rest): install.md, [lexical-only.md](docs/operator/lexical-only.md) (deployment without GPU sidecars), [model-guide.md](docs/operator/model-guide.md) (GPU configuration selection and proof), provisioning.md and provisioning-gpu.md, sidecars.md, supervisor-config.md and supervisor-operations.md, health-checks.md, connectors.md, slack-connector.md, visibility.md (visibility.yaml, bot onboarding), secrets.md, topics-config.md, drain-run.md, serve.md (startup, shutdown, release validation), query-log.md, upgrade-and-availability.md (upgrade runbook), availability.md (availability semantics, failure matrix)
- **Surface reference, by topic** (docs/reference/): query.md and query-results.md (query, annotate, the result page), fetch.md (full message text by ID), status.md and status-callers.md (status), posters.md, membership.md, topic-overview.md, topic-data.md, topic-writes.md and topic-reads.md (Topics), connector-deployments.md, mcp.md (transports, mcp-stdio, argument validation), operator-commands.md (serve, supervise, secrets, install), pagination.md
- **recall-search skill (the agent skill operators copy into each bot's directory; README install step 13)**: docs/skills/recall-search/SKILL.md
- **Release procedure (validate, tag, install, version check)**: docs/release.md
- **Test writing guide**: docs/guides/test-writing-guide.md, the entry point; the repo-specific contracts are in test-writing-contracts.md and the Topic test rules in test-writing-topics.md beside it
- **Evals (the retrieval eval and its batch planner; the name-matching eval)**: test/eval/README.md and test/eval/NAME-MATCHING.md
- **Test review guide**: docs/guides/test-review-guide.md
- **Doc writing guide**: docs/guides/doc-writing-guide.md
- **Bug writing guide**: docs/guides/bug-writing-guide.md
- **Build and test commands**: docs/guides/test-writing-guide.md#running
