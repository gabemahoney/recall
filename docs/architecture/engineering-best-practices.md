# Engineering best practices

Cross-cutting engineering rules for this repo. Each section below is one
practice; new practices get their own section as they are adopted. These are
review-time rules: /code-review and /doc-review passes check changed code and
docs against this document.

---

## Surface parity

**Rule:** CLI, MCP (stdio transport), and MCP (HTTP transport) are
first-class, co-equal surfaces for this service. Every capability the service
exposes must present the identical method/tool signature across all of them —
no surface-specific shortcuts, no extra fields on one surface, no divergent
semantics.

Concretely:

- A capability lands on all surfaces in the same change, with the same
  parameter set, defaults, validation rules, and error wording conventions.
- Response payloads are shared structs, byte-identical across surfaces
  (e.g. the `*core.Page` envelope returned by query on every surface).
- Surface bindings only parse arguments and render results; all behavior
  lives in one core package. A surface binding is the wrong place for logic.
- Deliberate exceptions (e.g. `recall ingest slack forget` being CLI-only
  for destructive-operation safety) must be documented with rationale in
  [docs/reference/surfaces.md](../reference/surfaces.md), not left implicit.

This generalizes the existing SR-7.1 principle already documented in
[docs/reference/surfaces.md](../reference/surfaces.md): CLI, MCP, and REST
currently share one core implementation — query, annotate, and status execute
through one core package, and the bindings only parse args and render
results. Same principle, extended to cover the stdio and HTTP MCP transports
once bee `b.ext` (MCP server: support stdio and HTTP transports) lands. The
transports added by `b.ext` are not secondary access paths; they carry the
exact same tool signatures as the existing Unix-socket MCP surface.

---

## Dead & obsolete code

**Rule:** Remove it; don't comment it out or leave it "just in case." Version
control is the safety net.

- No commented-out code blocks, unused functions/variables/imports, or old
  implementations left behind after a refactor.
- No debugging artifacts: stray `fmt.Println`/`log.Printf` debug lines, dead
  build tags, orphaned TODO comments.

---

## Error handling

**Rule:** Errors are a first-class concern. Check every error; make messages
actionable.

- Never discard an error with `_` unless the impossibility is obvious at the
  call site; if genuinely ignorable, say why in a comment.
- Wrap with context when crossing a package boundary
  (`fmt.Errorf("loading model config: %w", err)`) so failures name the
  operation, not just the syscall.
- Resource cleanup via `defer` immediately after acquisition (files,
  connections, locks, test servers).
- Error messages tell the operator what went wrong and what to do about it
  (the Makefile's "fail fast naming the missing backend" is the house style —
  keep it).

---

## Testing

**Rule:** Keep the suite's line count low while keeping coverage meaningful.
Coverage comes from cases, not from test count. Full conventions live in
[docs/guides/test-writing-guide.md](../guides/test-writing-guide.md) and the
review checklist in [docs/guides/test-review-guide.md](../guides/test-review-guide.md).

- Test behavior, not implementation — assert on outputs and observable state,
  not on which internal calls were made.
- 3+ tests differing only in inputs → one table-driven test with descriptive
  case names.
- Prefer real dependencies over mocks: use the `testkit` harnesses and real
  filesystem/sidecar fixtures. A test needing heavy mocking is usually testing
  at the wrong level — move it up to an acceptance test.
- No meta-tests: don't test fixtures or helpers; real tests validate them.
  (Exception: `testkit` harness code complex enough to have its own bugs may
  keep its existing `_test.go` coverage.)
- Before adding a test file, search for an existing file covering the same
  area and extend it.

---

## Review prioritization

Not all findings are equal. Review passes report in this order:

1. Security vulnerabilities — fix immediately
2. Logic errors — fix immediately
3. Surface-parity violations — fix before merge (see Surface parity above)
4. Missing tests — add before merge
5. Architecture problems — address in current work if feasible
6. Code quality — address if touched, don't go hunting
7. Style nits — let `gofmt`/`go vet` handle it
