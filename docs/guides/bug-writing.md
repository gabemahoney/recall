# Bug writing guide

How to file a bug in the Bugs hive. A good bug report lets someone
reproduce and fix the issue without asking follow-up questions.

Bugs are bee tickets in the Bugs hive (statuses: `open`, `finished`),
created with the bees CLI. One bug per ticket — two issues means two
tickets.

## Title

Short, specific, and descriptive. State what is broken, not what you
were doing.

- Bad: "query broke"
- Good: "semantic query returns empty page when cursor spans an embed-queue drain"

## Body structure

### Steps to reproduce

Numbered steps with exact, copy-pasteable commands — every flag, every
argument. Name the surface used (CLI, MCP, or REST), since a surface-parity
bug may reproduce on only one; when the surface is MCP, also name the
transport (stdio bridge vs HTTP), since a bug can be transport-specific.

### Environment

- recall version / git commit
- Surface: CLI / MCP / REST (if MCP, name the transport: stdio bridge or HTTP)
- Sidecar state: TEI and llama-server endpoints, reachable or not,
  GPU- or CPU-backed if relevant
- Relevant prior state: state directory contents, `model_config.yaml`,
  corpus/ingest state, in-flight upgrade

### Expected result

What should have happened. Cite the contract it comes from when one
exists (docs/reference/surfaces.md, an SR, an architecture doc).

### Actual result

What actually happened. Include the full error message or unexpected
output verbatim — don't paraphrase.

### Why this is a bug

If it isn't obvious, explain what contract or documented behavior the
actual result violates. Surface-parity divergences are always bugs
unless documented as deliberate exceptions in
docs/reference/surfaces.md.

## Tips

- If you can't reproduce it reliably, say so and describe what you tried.
- For test failures: include the exact `go test` invocation or
  `make release-validate` output, the failing test name, and whether the
  untagged suite also fails.
- Reference related tickets or the commit that introduced the behavior
  when known.
