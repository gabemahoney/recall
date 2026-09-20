# recall — semantic search service

## Best Practices

Project-specific engineering best practices live in
[docs/architecture/engineering-best-practices.md](docs/architecture/engineering-best-practices.md).
Review passes (/code-review, /doc-review) should check changes against that
document. Key rule: CLI, MCP, and REST are three co-equal logical surfaces
(MCP is served over both the stdio and HTTP transports) — every capability
must present identical signatures and semantics on all of them (see the
Surface parity section). Intended consumers are LLM agents, via a skill:
agents use MCP (tool calls) and the CLI (skill shell commands); REST exists
today but is not how agents are expected to reach the service (removal is
proposed in idea bee b.256).

## Documentation Locations

- **Engineering best practices**: docs/architecture/engineering-best-practices.md
- **Internal architecture docs**: docs/architecture/
- **Customer-facing docs**: README.md (docs map inside), docs/operator/, docs/reference/surfaces.md
- **Test writing guide**: docs/guides/test-writing-guide.md
- **Test review guide**: docs/guides/test-review-guide.md
- **Doc writing guide**: docs/guides/doc-writing-guide.md
- **Bug writing guide**: docs/guides/bug-writing.md
