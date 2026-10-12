package topickey

import (
	"unicode"
	"unicode/utf8"
)

// charClass is the one per-character classification of the key pipeline:
// which of the two Unicode sets the rules read a character belongs to. The
// whole-string check and the streaming Validator both classify through
// classify, so the two cannot drift.
type charClass uint8

const (
	// classWhiteSpace: the character has the White_Space property
	// (trimmed at the ends of a key).
	classWhiteSpace charClass = 1 << iota
	// classControlOrFormat: general category Cc or Cf (refused inside a
	// trimmed key).
	classControlOrFormat
)

// classify returns the classes of r. A character can hold both: U+0009 to
// U+000D and U+0085 are White_Space and Cc, trimmed at the ends and refused
// inside. Invalid UTF-8 never reaches it as a character: an invalid byte
// decodes to utf8.RuneError with width 1, which callers handle before
// classifying.
func classify(r rune) charClass {
	var c charClass
	if unicode.Is(unicode.White_Space, r) {
		c |= classWhiteSpace
	}
	if unicode.In(r, unicode.Cc, unicode.Cf) {
		c |= classControlOrFormat
	}
	return c
}

// Validator is the streaming form of the key validity rules. It is fed one
// item's bytes in successive chunks, split anywhere (a multi-byte character
// included), and at the end reports the first rule the item breaks, or none,
// exactly as Parse reports it for the concatenated bytes: Parse is the
// definition (trim leading and trailing White_Space; then empty, then not
// valid UTF-8, then a Cc or Cf character, in that order).
//
// It exists for callers that must still give an item its tier-5 verdict at
// its position after they have stopped retaining its bytes (a call past the
// per-call limit, where one item can itself be many MiB). Its memory is
// constant whatever the item's length: at most the three bytes of a character
// cut by a chunk end, and a few flags. It produces no written or folded form;
// a caller that keeps the bytes uses Parse.
//
// Leading White_Space is skipped. A run of White_Space characters seen after
// content stays undecided until a non-White_Space character follows (the run
// is then inside the key, so a Cc character in it counts) or the item ends
// (the run is trimmed and does not count). An invalid byte is not
// White_Space, so, as in Parse, it ends trimming and counts as invalid UTF-8
// wherever it is.
//
// The zero value is ready. A Validator is not safe for concurrent use.
type Validator struct {
	// carry holds the first bytes of a character cut by the previous chunk.
	carry  [utf8.UTFMax]byte
	carryN int

	// content: a non-White_Space character (or invalid byte) was seen.
	content bool
	// invalid: an invalid UTF-8 byte was seen in the trimmed form.
	invalid bool
	// control: a Cc or Cf character was seen in the trimmed form.
	control bool
	// pendingControl: the current trailing White_Space run holds a Cc
	// character (U+0009 to U+000D, U+0085).
	pendingControl bool
}

// Reset readies v for a new item.
func (v *Validator) Reset() { *v = Validator{} }

// Write feeds the next chunk of the item.
func (v *Validator) Write(p []byte) {
	// Complete a character cut by the previous chunk, a byte at a time. A
	// prefix that cannot become a character is decided at once (FullRune
	// counts it as complete), and the bytes after it are read again.
	for v.carryN > 0 && len(p) > 0 {
		v.carry[v.carryN] = p[0]
		v.carryN++
		p = p[1:]
		for v.carryN > 0 && utf8.FullRune(v.carry[:v.carryN]) {
			_, w := utf8.DecodeRune(v.carry[:v.carryN])
			v.step(v.carry[:w])
			v.carryN = copy(v.carry[:], v.carry[w:v.carryN])
		}
	}
	for len(p) > 0 {
		if !utf8.FullRune(p) {
			// A possibly incomplete character at the chunk's end.
			v.carryN = copy(v.carry[:], p)
			return
		}
		_, w := utf8.DecodeRune(p)
		v.step(p[:w])
		p = p[w:]
	}
}

// step takes one whole character, or one invalid byte, b.
func (v *Validator) step(b []byte) {
	r, w := utf8.DecodeRune(b)
	if r == utf8.RuneError && w == 1 {
		v.content, v.invalid = true, true
		v.settlePending()
		return
	}
	c := classify(r)
	if c&classWhiteSpace != 0 {
		if v.content && c&classControlOrFormat != 0 {
			v.pendingControl = true
		}
		return
	}
	v.content = true
	v.settlePending()
	if c&classControlOrFormat != 0 {
		v.control = true
	}
}

// settlePending decides the White_Space run before a non-White_Space
// character: it is inside the key now.
func (v *Validator) settlePending() {
	if v.pendingControl {
		v.control = true
		v.pendingControl = false
	}
}

// Verdict returns the first rule the item fed so far, ended here, breaks,
// or RuleNone. It can be called at any point and does not change v: a later
// Write continues the same item.
func (v *Validator) Verdict() Rule {
	invalid, content := v.invalid, v.content
	// Bytes of a character cut at the end never complete: each is an
	// invalid byte, as utf8.ValidString finds them.
	if v.carryN > 0 {
		invalid, content = true, true
	}
	switch {
	case !content:
		return RuleEmpty
	case invalid:
		return RuleInvalidUTF8
	case v.control:
		return RuleControlOrFormat
	}
	return RuleNone
}
