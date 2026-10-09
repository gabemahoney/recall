# Doc writing guide

Style and placement conventions for this repo's documentation. Used by
doc-writing agents and by /doc-review as review criteria.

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

- **Document the present state only.** No legacy behavior, no history of
  how the code used to work, no "previously/now" narration. Git history
  records the past.
- **No code listings in architecture docs.** Arch docs state guidelines,
  invariants, and design rationale, and serve as a quick reference —
  readers (human or LLM) can read the code itself. Small command-line
  invocations and config snippets are fine; function bodies are not.
- **Customer-facing docs stay happy-path.** README and operator docs give
  concrete, copy-pasteable commands for the supported path. Failure
  matrices and edge-case semantics belong in reference/architecture docs.
- **Update docs in the same change as the behavior.** A user-visible
  change updates README/operator/reference docs; an internal design
  change updates the relevant architecture doc. /doc-review checks this.
- **Surface parity applies to docs.** When a capability's docs are
  updated, cover all surfaces it exists on (CLI flag, MCP parameter)
  with consistent naming; deliberate surface exceptions are
  documented with rationale in docs/reference/surfaces.md.
- **The README does not link to extended docs**, with one exception: its
  Install section is a complete, numbered install guide, and each step
  links to its section of `docs/operator/setup.md` for depth. Otherwise no
  docs index and no "see docs/... for more" pointers — readers find
  extended docs on their own, and agents find them via the Documentation
  Locations section in CLAUDE.md. Keep the README to what the tool is, how
  to install and run it, and current-state operational quick reference. Adding or renaming a doc that
  is a Documentation Locations pointer target updates CLAUDE.md, not the
  README.
- **Link, don't duplicate.** State a fact in one canonical place and link
  to it; duplicated prose drifts.
