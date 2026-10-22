# testkit JSONL connector fixtures

Fixtures for the JSONL connector (`internal/ingest/jsonl`), in JSONL
connector format v1. This is not the seed-corpus format of
`testkit/testdata/corpus/` (see that README for which format is which).
The format, its record kinds and the connector's reading and error
semantics are documented once, in the "JSONL connector" section of
`docs/architecture/ingester.md`.

## Fixture roles

`testkit/jsonl_fixtures.go` names every fixture with a
`JSONLFixture*` constant and describes each in its doc comment:

- **Main fixture.** Two bot posters, a human poster (the token-owner
  analogue), a gone bot, a poster whose bot flag is unknown, and a
  poster that appears only as a message author. Two channels with
  different members, a DM between a bot and the human, and a
  conversation no bot is in. One distinctive token per conversation,
  in every message of that conversation. A thread whose root is stored
  before its first reply, a thread with a reply, a mention, an edit, a
  delete, and messages with and without `author_name`.
- **Malformed line, and the same file fixed.** A malformed record at a
  known line with valid records before and after it; the fixed copy
  differs only on that line.
- **Unknown version.** A header naming a version other than 1.
- **Shrink before and after.** A file and a shorter rewrite of it.
- **Replace longer.** A rewrite that is longer and differs from its
  first record on: a replacement that is not a shrink.
- **Colon conversation and colon message.** A conversation ID and a
  message ID that contain `:`.

One fixture role has no file here: the testingester-corpus role is the
first seed-corpus file, which the connector must refuse as an unknown
format.

## Constants and drift

Only `*.jsonl` files in this directory are embedded and checked, so
this README is neither. Every ID, name, token, line number and expected
state comes from constants in `testkit/jsonl_fixtures.go`. Each fixture
file has a spec there (`JSONLFixtureSpecs`), and the drift check runs
in both directions every time a fixture is loaded: the set of files
must equal the set of specs, every file line must match its spec's
rendered record (compared as JSON values), and the parser must report
exactly each failure fixture's declared line and reason. To change a
fixture, change its spec and then the file, so the two agree.

## Append scripts

The records a test appends between cycles are constants too
(`JSONLScript*` in `testkit/jsonl_fixtures.go`): a rename A to B and
back (as two appends, or as one append that is read in one cycle and
so within one clock second), a join, a leave, a poster going gone, and the first reply to
the late-root thread. `JSONLHarness.AppendScript` appends them.

## No literals

No test file outside `testkit` may contain a fixture ID, name or
token as a literal; use the constants. The distinctive literals are in
the corpus-literal deny-set (`AllJSONLIDLiterals` and `AllJSONLTextLiterals`).
No test file contains inline JSONL either: build records with
`JSONLRecord` and render them with the helpers in
`testkit/jsonl_records.go`.
