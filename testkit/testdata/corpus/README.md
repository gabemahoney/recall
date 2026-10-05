# testkit corpus

One `<channel>.jsonl` file per Slack-style channel, in the deterministic
testingester JSONL event format defined in
`internal/ingest/testingester/format.go`. This seed corpus is authored
in that format and consumed by `testkit.Load`. The format is unchanged,
and there are no further variants of this format.

## Which format is which

Two JSON Lines formats live under `testkit/testdata/`, and they are not
interchangeable:

- **This directory** holds the testingester and seed-corpus format.
  Each line is one ingest event (`new_item`, `edit` or `delete`), with
  no header.
- **`testkit/testdata/jsonl/`** holds fixtures in the JSONL connector
  format v1, read by the JSONL connector (`internal/ingest/jsonl`).
  Those files open with a format header line and carry poster,
  conversation, message, edit and delete records.

A corpus file from this directory given to the JSONL connector is
refused as an unknown format (`malformed_source` at line 1). The
connector tests use exactly that refusal as one of their fixtures.

## Lines

Every line is either

- blank / starting with `#` → skipped, or
- a JSON object matching `testingester.Line` — exactly one of
  `new_item` / `edit` / `delete` populated per the `kind` discriminator.

## Constraints

Enforced by `testkit.Load`:

- Every `.jsonl` file's basename must correspond to a channel constant
  in `testkit/constants.go`, and every `new_item`'s `scope` must equal
  that channel name.
- Every `external_id` must have a matching `Item*` constant; every
  `Item*` constant must have a matching corpus row. Drift in either
  direction fails Load loudly.
- `source` is always `slackfake` (see `testkit.SourceSlackfake`).
- Timestamps are fixed RFC 3339 literals — no wall-clock, no
  relative-to-now — so browse `after` / `before` assertions stay
  deterministic.

The SR-10.1 no-literals rule: no test file outside `testkit` may
embed any of these channel names, external IDs, author names, or
distinctive text fragments as a literal. Reach for a constant instead.
