// Package testkit is recall's canonical test scaffolding: it loads the
// seed corpus at testkit/testdata/corpus/*.jsonl into a fresh state
// directory and returns a handle whose named constants are the ONLY
// way non-testkit test files may refer to corpus content.
//
// # No-literals-outside-testkit contract (SR-10.1)
//
// No test file outside this package may embed a corpus channel name,
// author, external ID, timestamp, or distinctive text fragment as a
// literal. Every such reference goes through a named constant exported
// here (or a field on the Handle). A meta-test enforces this by
// deriving a deny-set from the corpus and failing any non-testkit test
// file that contains those literals — so if you find yourself typing
// "corp-..." in a test, add or use a constant instead.
//
// # Corpus location
//
// The corpus lives at testkit/testdata/corpus/<channel>.jsonl and is
// embedded into the package binary via //go:embed. This choice (over
// runtime.Caller path resolution) makes Load work identically from any
// test in the module, from any working directory, and requires no
// absolute paths. The trade-off is that a corpus edit requires a
// package rebuild — acceptable, because corpus edits are rare and every
// test against them should be re-run anyway.
//
// # Drift enforcement
//
// Load fails LOUDLY when constants and corpus drift in either direction:
//
//   - a channel constant with no matching *.jsonl file
//   - a *.jsonl file with no matching channel constant
//   - an Item* constant not present in the corpus
//   - a corpus row whose external ID has no Item* constant
//
// This tightens SR-10.1 into a runtime invariant: the corpus and the
// exported constant surface are always synchronized.
//
// # Parallel isolation
//
// Load calls testing.TB.TempDir() for the SQLite state directory and
// registers testing.TB.Cleanup for the store handle, so parallel
// subtests each get an isolated database automatically.
//
// # Options and forward-compat
//
// The Options struct is intentionally small in E1 (StateDir override,
// Channels filter) but is the anchor point for the SR-10.2 harness
// factory (fake embedder / fake chunker / three-surface handle) that
// later Epics will grow around Load.
package testkit
