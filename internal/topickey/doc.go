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
// Parse runs these steps in order on one raw key:
//
//  1. Trim: leading and trailing characters with the Unicode
//     White_Space property are removed. Nothing inside the key is
//     touched.
//  2. Validate the trimmed form, stopping at the first rule it breaks
//     (see below).
//  3. Written form: the trimmed form, byte for byte. It is what a Topic
//     displays.
//  4. Folded form: NFC normalization of the written form, followed by
//     full case folding with the default (non-Turkic) mappings.
//
// Two keys are the same key exactly when their folded forms are
// byte-identical. So "Example Person", "EXAMPLE PERSON" and
// "  example person " are one key, and "Straße" and "STRASSE" are one
// key.
//
// # Validation order and rule texts
//
// The trimmed form is checked in this order, and only the first broken
// rule is reported:
//
//  1. empty: RuleTextEmpty, "empty after trimming whitespace". An
//     all-whitespace key reports this before any other check.
//  2. not valid UTF-8: RuleTextInvalidUTF8, "not valid UTF-8".
//  3. holds a character of general category Cc or Cf:
//     RuleTextControlOrFormat, "contains a control or format
//     character". This covers U+0000, a tab or newline inside a key,
//     U+200B, U+202E, U+FEFF and the zero-width joiner of an emoji
//     sequence.
//
// A refusal is an *Error whose text is "<param>: <rule text>". param
// is the label the caller passes to Parse: ParamKey ("key"),
// ParamIntoKey ("into_key"), ParamFromKey ("from_key") or
// AliasParam(i) ("aliases[<i>]"). The text never holds any byte of the
// submitted key. Callers tell rules apart with errors.As and the Rule
// field, never by parsing the text.
//
// The RuleText constants are the single source of the three rule
// texts. The core error catalogue references them and never holds a
// copy.
//
// # What is not normalized
//
// Only trimming, NFC and case folding change a key. Everything else is
// kept:
//
//   - Accents: "Example Persón" and "Example Person" are two keys. A
//     decomposed accent is composed by NFC in the folded form only.
//   - Internal whitespace: runs of spaces, U+00A0 and U+3000 inside a
//     key are kept as written and are not collapsed.
//   - Punctuation.
//
// There is no fuzzy, phonetic or prefix matching, no compatibility
// (NFKC) normalization, and no lookup of posters or names: a key is
// never resolved to a person. This differs on purpose from
// internal/namenorm, whose lookup form for poster names applies NFKC,
// strips accents, collapses internal whitespace and drops a leading
// "@". The two packages share no code and neither calls the other.
//
// # The Unicode 15.0.0 freeze
//
// Every Unicode data source the pipeline uses is pinned to
// UnicodeVersion, 15.0.0: White_Space, Cc and Cf from the standard
// library's unicode package, NFC from golang.org/x/text/unicode/norm,
// and full case folding from golang.org/x/text/cases. DataSources
// reports each source with the version its provider declares. Any
// data source the pipeline adds joins that list.
//
// A guard test fails the build when any reported source is not
// 15.0.0, when any of the five sources is missing from DataSources, or
// when UnicodeVersion is not 15.0.0. It compares against its own
// literal, so editing UnicodeVersion cannot satisfy it. A golden table
// pins outcomes for a fixed character set whose folding depends on the
// 15.0.0 data and on folding being full, non-Turkic and after NFC:
// U+00DF and U+1E9E fold to "ss"; capital, small and final sigma fold
// to small sigma; U+0130 folds to "i" followed by U+0307, and "I"
// folds to "i", never to dotless i; and characters assigned after
// 15.0.0 (such as U+A7CB, U+10D50 and U+2EBF0) are accepted and fold
// to themselves.
//
// When the guard fails, typically after a Go toolchain or
// golang.org/x/text upgrade, never relax the guard, its literal or the
// golden table. The package must instead carry the 15.0.0 data itself,
// so that its results stay those of 15.0.0 whatever the toolchain
// ships. Stored folded keys are never recomputed, so no stored Topic
// is ever split or joined by a Unicode change.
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
