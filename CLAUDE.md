# recall — semantic search service

## Workflow and guides

Work follows the Apiary workflow. Its seven guides (engineering, test, doc writing, build commands, bug writing, release, research) are in the Project Folder's `.apiary/`, one level up from this repo, and win on any conflict with the docs below.

Key rule: CLI and MCP are co-equal surfaces (MCP over both stdio and Streamable HTTP), with identical signatures and semantics for every capability. Consumers are LLM agents, through a skill.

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
