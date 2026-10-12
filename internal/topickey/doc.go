// Package topickey is the one key pipeline for Topic keys and aliases.
//
// Every Topic operation, the Topic store and the tests turn a raw key
// or alias into its written and folded forms through Parse, and
// nothing else computes those forms. A folded key is stored once and
// never recomputed. A second implementation of the pipeline, however
// close, would let stored folded keys and the folded forms of incoming
// queries drift apart, splitting or joining Topics and leaving stored
// keys unaddressable.
//
// # The pipeline
//
// Parse trims leading and trailing Unicode White_Space, validates the
// trimmed form (empty, not valid UTF-8, then a Cc or Cf character,
// reporting the first rule broken as an *Error, never by text), keeps the
// trimmed form as the written form and derives the folded form by NFC
// then full, non-Turkic case folding. Two keys are the same key exactly
// when their folded forms are byte-identical. The RuleText constants are
// the single source of the rule texts; the core error catalogue
// references them and never holds a copy. Callers tell rules apart with
// errors.As and the Rule field, never by parsing the text.
//
// Validator is the streaming form of the validity rules, for an item whose
// bytes are no longer retained (an alias past the per-call limit still gets
// its tier-5 verdict at its position). Fed one item in chunks split
// anywhere, it reports the same first rule as Parse does for the
// concatenated bytes, in constant memory, through the same per-character
// classification, and produces no written or folded form.
//
// Every Unicode data source is pinned to UnicodeVersion, 15.0.0, and
// DataSources reports each source with the version its provider declares,
// so a guard test can fail the build when one drifts. Never relax the
// guard, its literal or the golden table.
//
// The steps, the validation order and rule texts, what is not normalized,
// how the key differs from internal/namenorm, the freeze and the golden
// table are in docs/architecture/topics.md, section "The key pipeline and
// the Unicode freeze".
//
// # Concurrency and imports
//
// Parse, DataSources, AliasParam and Rule.Text are safe for concurrent
// use: Parse builds a new case folder per call and the package holds
// no mutable state.
//
// The package is a leaf. It imports only the standard library and
// golang.org/x/text, and never another package of this module, so
// internal/core and every store can import it.
package topickey
