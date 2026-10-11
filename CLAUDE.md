# recall — semantic search service

## Best Practices

Project-specific engineering best practices live in
[docs/architecture/engineering-best-practices.md](docs/architecture/engineering-best-practices.md).
Review passes (/code-review, /doc-review) should check changes against that
document. Key rule: CLI and MCP are two co-equal logical surfaces (MCP is
served over both the stdio and Streamable HTTP transports) — every capability
must present identical signatures and semantics on both (see the
Surface parity section). Intended consumers are LLM agents, via a skill:
agents use MCP (tool calls) and the CLI (skill shell commands); REST has been
removed (per idea bee b.256).

## Documentation Locations

- **Engineering best practices**: docs/architecture/engineering-best-practices.md
- **Internal architecture docs**: docs/architecture/
- **Read-path visibility (the decision every core message read takes, and where it is enforced)**: docs/architecture/read-path-visibility.md
- **Name matching (how name queries are scored and posters ranked, and the tuning rule)**: docs/architecture/name-matching.md
- **Model upgrade (serve's startup routing on the embedding model, the upgrade engine's lifecycle, crash safety and invariants)**: docs/architecture/model-upgrade.md
- **Topics (the Topic caller classification, admin targeting, the error tiers and catalogue, the usage read, the add and staged writes with the owner lease, storage and isolation, liveness, the key pipeline, the row budget and read bounds, batch spacing)**: docs/architecture/topics.md
- **Customer-facing docs**: README.md, docs/operator/, docs/reference/surfaces.md
- **recall-search skill (the agent skill operators copy into each bot's directory; README install step 13)**: docs/skills/recall-search/SKILL.md
- **Release procedure (validate, tag, install, version check)**: docs/release.md
- **Test writing guide**: docs/guides/test-writing-guide.md
- **Test review guide**: docs/guides/test-review-guide.md
- **Doc writing guide**: docs/guides/doc-writing-guide.md
- **Bug writing guide**: docs/guides/bug-writing.md
