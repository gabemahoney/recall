# testkit corpus

One `<channel>.jsonl` file per Slack-style channel, in the deterministic
testingester JSONL event format defined in
`internal/ingest/testingester/format.go` — the same format is authored
here and consumed by `testkit.Load`. Do NOT invent a second format.

Every line is either

- blank / starting with `#` → skipped, or
- a JSON object matching `testingester.Line` — exactly one of
  `new_item` / `edit` / `delete` populated per the `kind` discriminator.

Constraints enforced by `testkit.Load`:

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
