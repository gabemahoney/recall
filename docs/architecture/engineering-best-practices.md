# Engineering best practices

Cross-cutting engineering rules for this repo. Each section below is one
practice; new practices get their own section as they are adopted. These are
review-time rules: /code-review and /doc-review passes check changed code and
docs against this document.

---

## Surface parity

**Rule:** CLI and MCP are two first-class, co-equal logical surfaces for this
service; the MCP surface is served over two transports (stdio and Streamable
HTTP). Every capability the service exposes must present the identical
method/tool signature across both surfaces — no surface-specific shortcuts, no
extra fields on one surface, no divergent semantics.

Concretely:

- A capability lands on all surfaces in the same change, with the same
  parameter set, defaults, validation rules, and error wording conventions.
- Response payloads are shared structs, byte-identical across both surfaces
  (e.g. the `*core.Page` envelope returned by query on every surface).
- Surface bindings only parse arguments and render results; all behavior
  lives in one core implementation. A surface binding is the wrong place for
  logic — the bindings parse, the core executes.
- Deliberate exceptions (e.g. `recall ingest slack forget` being CLI-only
  for destructive-operation safety) must be documented with rationale in
  [docs/reference/surfaces.md](../reference/surfaces.md), not left implicit.

### Recorded deviation: query `intent` requiredness

The `intent` query parameter is present on both surfaces with identical
semantics (diagnostics-only, whitespace-trimmed, stored in `query_log.intent`,
no ranking effect, cursor-exclusive), but its **requiredness deliberately
differs**: `intent` is **required on fresh MCP `recall_query` calls** and
**optional on the CLI**.

Rationale: only the MCP surface has a machine-read parameter schema that an agent
reliably fills, so requiring `intent` there captures the underlying
natural-language question without depending on a human to supply it. The CLI is
driven by callers (humans, scripts) for whom a hard requirement would be
friction with no reliable capture guarantee, so `intent` stays optional there.

This is the one sanctioned per-surface signature difference for `intent`; the
per-surface requiredness, the cursor-exclusivity behavior, and the MCP
breaking-change callout are documented in
[docs/reference/surfaces.md](../reference/surfaces.md#recall_query).

This generalizes the SR-7.1 principle documented in
[docs/reference/surfaces.md](../reference/surfaces.md): CLI and MCP share one
core implementation — query, annotate, and status execute through one core
package, and the bindings only parse args and render results. The
MCP surface's stdio and HTTP transports are not secondary access paths; both
expose the shared core tool set (`recall_query`, `recall_annotate`,
`recall_status`) through that same core package.

### Guidance parity: query-shape advice lives in FOUR places

Parity applies to agent-facing *guidance text*, not just signatures. The
query-shape/mode advice (when to use browse vs. lexical vs. hybrid, good/bad
example pairs, "match the mode to the question") is duplicated across four
locations that must be kept consistent:

1. `.claude/skills/eval-planner/SKILL.md` — the eval planner's skill
   instructions.
2. [docs/reference/surfaces.md](../reference/surfaces.md) — the CLI
   `recall query` section.
3. The CLI `--help` long text in `cmd/recall/query.go`.
4. The MCP tool description (`queryToolDescription`) in
   `internal/mcp/server.go`.

**Failure mode this note prevents (observed 2026-09-20):** after rebalancing
the guidance, only `surfaces.md` was slated for the fix — but the live eval
planner never reads `surfaces.md`. Its own skill instructions tell it to learn
the CLI surface *only* from `recall query --help`, so the stale one-sided
wording in `query.go` would have kept steering it, and a baseline eval re-run
would have measured the old guidance while everyone believed the fix had
landed. The edit "landed" in docs while the behavior-bearing copy stayed
stale.

**Rule:** whenever query-mode/type guidance changes — a new query type, a new
good/bad example, a changed mode recommendation — update all four locations in
the same change, and before considering the change complete, grep the repo for
the guidance's key phrases (e.g. the old recommendation's distinctive wording)
to confirm no stale copy remains.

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

## Formatting

**Rule:** All committed Go code must be gofmt-clean **repo-wide** at all times.
A formatting check must never be scoped to the files a single change touched:
diff-scoped checks cannot see repo-wide drift, since a file left unformatted
outside the current diff is invisible to a check that only looks at that diff.

Enforcement — two independent mechanisms, both reading the same `gofmt -l .`
signal over the whole tree:

- A repo-wide gofmt test runs on every untagged `go test ./...`, so the
  standard verification command (`go build ./... && go vet ./... && go test
  ./...`) reports formatting drift. `go vet` does not check formatting, so this
  test is what closes that gap. Caveat: Go's test cache can serve a stale
  `(cached)` PASS — the gofmt subprocess's file reads are invisible to the
  cache, so drift in a file the testkit package doesn't compile does not
  invalidate a cached result. Fresh checkouts, CI, and `-count=1` runs catch
  the drift; `make fmt-check` below is the always-fresh authoritative gate.
- The standalone `make fmt-check` target runs `gofmt -l .` repo-wide, fails
  non-zero, and names the offending files. It is read-only (never `gofmt -w`):
  the fix is a deliberate `gofmt -w .`, not a silent in-place rewrite mid-
  verification.

---

## Review prioritization

Not all findings are equal. Review passes report in this order:

1. Security vulnerabilities — fix immediately
2. Logic errors — fix immediately
3. Surface-parity violations — fix before merge (see Surface parity above)
4. Missing tests — add before merge
5. Architecture problems — address in current work if feasible
6. Code quality — address if touched, don't go hunting
7. Style nits — let `gofmt`/`go vet` handle it; gofmt cleanliness is enforced
   repo-wide by the gate (see Formatting above), so don't hand-flag it
