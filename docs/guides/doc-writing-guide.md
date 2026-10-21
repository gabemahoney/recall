# Doc writing guide

Where recall's docs go and its doc rules. It adds to the Project's
`.apiary/doc-writing-guide.md`, which wins on any conflict.

## Where things go

| Audience | Location | Contents |
|----------|----------|----------|
| Users/operators, first contact | `README.md` | What recall is, the complete install guide, release validation entry point |
| Operators | `docs/operator/` | Setup, upgrade, runbooks |
| Callers of the surfaces | `docs/reference/` | CLI/MCP reference, contracts (pagination, filters) |
| Engineers | `docs/architecture/` | Design, guidelines, invariants |
| Engineers/agents | `docs/guides/` | How-to-work-here guides (this file, test guides) |

New content goes in the existing doc whose audience matches; create a new
file only when no existing doc's scope fits.

## Rules

- **Small commands and config snippets are fine in architecture docs;**
  function bodies are not.
- **Update docs in the same change as the behavior.** A user-visible
  change updates README/operator/reference docs; an internal design
  change updates the relevant architecture doc.
- **Surface parity applies to docs.** Cover every surface a capability
  exists on (CLI flag, MCP parameter) with consistent naming; deliberate
  surface exceptions are documented in docs/reference/surfaces.md.
- **The README's Install section is the one exception to its no-links
  rule:** it is a complete, numbered install guide, and each step links to
  its section of `docs/operator/setup.md`. Agents find the other docs
  through Documentation Locations in CLAUDE.md, so adding or renaming one
  of those docs updates CLAUDE.md, not the README.
