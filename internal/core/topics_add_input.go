package core

// The value-input accumulator: the one place the facts about a call's
// value items are computed (SR-5.1, SR-4.5, SR-3.4, SR-7.2, SR-14.1,
// SR-14.2; Resolution 30). Design: docs/architecture/topics.md.
//
// # Why it exists
//
// Both bindings feed one core type, so both surfaces give identical errors
// and positions. The CLI streams positionals, then the content of
// --values-file or standard input, possibly far past 1 MiB; the MCP handler
// passes decoded items. Bindings only feed bytes: they never check
// emptiness, UTF-8, U+0000 or sizes (SR-14.1). Because tier 5 outranks tier
// 7, an empty or invalid item beyond either per-call limit must still be
// reported at its position, so the accumulator checks every item whether or
// not it keeps its bytes.
//
// # What it keeps
//
//   - the true total of bytes fed, counted as received (duplicates
//     included), overflow-safe for any input size (it saturates at the
//     largest int64);
//   - the item count, duplicates included;
//   - the exact bytes of every item while the running total is at most
//     TopicPerCallLimit and the count at most TopicPerCallItemLimit; once
//     either limit is passed, the retained bytes are dropped and nothing
//     more is kept. Both bytes and per-item records stay bounded whatever
//     the input size or item count;
//   - the lowest-position tier-5 failure and its rule. Each item is checked
//     in SR-3.4's order: empty, then not valid UTF-8 (validated correctly
//     across chunk boundaries), then contains U+0000. One predicate set
//     serves retained and unretained items.
//
// Bytes are taken exactly: no trimming, normalization, repair or U+FFFD. A
// zero-length item is an item (an empty one), never dropped.
//
// # Feeding
//
// Items are 0-based over the combined list, in feed order. Feed a whole
// item with AddItem, or one item in successive chunks with BeginItem, Write
// and EndItem. The same bytes in any chunk split give the same facts, total
// and retained items. The accessors read the state after the last item has
// ended.
//
// # Alias mode
//
// NewTopicAliasInput returns the same accumulator for an alias list (alias add
// and alias remove). The counting, the retention rule and the feeding are the
// same; only the per-item rules differ: an alias item is checked by the key
// pipeline's rules (empty after trimming, not valid UTF-8, a Cc or Cf
// character; internal/topickey's streaming Validator, so an item past the
// either per-call limit still gets its verdict at its position), and Failure returns
// the `aliases[<i>]: <rule text>` error. The retained items are the raw,
// untrimmed bytes; the caller runs topickey.Parse on them.
//
// A TopicValueInput is not safe for concurrent use. The zero value is ready.

import (
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/topickey"
)

// TopicValueInput accumulates a call's value items (see the file comment).
type TopicValueInput struct {
	total int64
	count int64
	over  bool

	// The retained items, nil once over either limit.
	items [][]byte

	// The item in progress.
	open    bool
	cur     []byte
	curLen  int64
	curNUL  bool
	curUTF8 utf8Stream

	// Alias mode: the key rules replace the value rules.
	alias   bool
	curKey  topickey.Validator
	failKey topickey.Rule

	// The lowest-position failure.
	failed   bool
	failPos  int64
	failRule TopicValueRule
}

// NewTopicAliasInput returns an accumulator in alias mode (see the file
// comment).
func NewTopicAliasInput() *TopicValueInput { return &TopicValueInput{alias: true} }

// BeginItem starts the next item. An item still open is ended first.
func (a *TopicValueInput) BeginItem() {
	if a.open {
		a.EndItem()
	}
	a.open = true
	a.cur = nil
	a.curLen = 0
	a.curNUL = false
	a.curUTF8 = utf8Stream{}
	a.curKey.Reset()
	if a.count >= TopicPerCallItemLimit {
		// The next item is beyond the count bound. Keep validating it, but
		// release all retained input before accepting any more bytes.
		a.items = nil
	} else if !a.over {
		a.cur = []byte{}
	}
}

// Write feeds the next chunk of the open item (an item is begun if none is
// open). The chunk is copied when it is retained: the caller may reuse it.
func (a *TopicValueInput) Write(p []byte) {
	if !a.open {
		a.BeginItem()
	}
	a.curLen += int64(len(p))
	if a.total > maxInt64-int64(len(p)) {
		a.total = maxInt64
	} else {
		a.total += int64(len(p))
	}
	if a.alias {
		a.curKey.Write(p)
	} else {
		if !a.curNUL {
			for _, c := range p {
				if c == 0 {
					a.curNUL = true
					break
				}
			}
		}
		a.curUTF8.write(p)
	}
	if a.total > TopicPerCallLimit {
		// Past the limit: stop retaining, drop what is held.
		a.over = true
		a.items = nil
		a.cur = nil
		return
	}
	if a.count >= TopicPerCallItemLimit {
		return
	}
	a.cur = append(a.cur, p...)
}

// EndItem ends the open item: it counts it, checks its rules and retains
// its bytes while both totals are within their limits. It does nothing when no
// item is open.
func (a *TopicValueInput) EndItem() {
	if !a.open {
		return
	}
	a.open = false
	pos := a.count
	a.count++
	if !a.failed && a.alias {
		if r := a.curKey.Verdict(); r != topickey.RuleNone {
			a.failed, a.failPos, a.failKey = true, pos, r
		}
	} else if !a.failed {
		switch {
		case a.curLen == 0:
			a.fail(pos, TopicValueEmpty)
		case !a.curUTF8.valid():
			a.fail(pos, TopicValueInvalidUTF8)
		case a.curNUL:
			a.fail(pos, TopicValueHasNUL)
		}
	}
	if !a.over && !a.OverItemLimit() {
		a.items = append(a.items, a.cur)
	}
	a.cur = nil
}

// AddItem feeds one whole item.
func (a *TopicValueInput) AddItem(b []byte) {
	a.BeginItem()
	a.Write(b)
	a.EndItem()
}

func (a *TopicValueInput) fail(pos int64, r TopicValueRule) {
	a.failed, a.failPos, a.failRule = true, pos, r
}

// Count is the number of items fed.
func (a *TopicValueInput) Count() int64 { return a.count }

// Total is the true total of bytes fed, past the limit included.
func (a *TopicValueInput) Total() int64 { return a.total }

// OverLimit reports that the total passed TopicPerCallLimit.
func (a *TopicValueInput) OverLimit() bool { return a.over }

// OverItemLimit reports that the supplied count passed TopicPerCallItemLimit.
// Byte overflow is checked separately so it can take precedence.
func (a *TopicValueInput) OverItemLimit() bool { return a.count > TopicPerCallItemLimit }

// Failure returns the tier-5 error of the lowest-position item that broke
// a value rule (in alias mode, a key rule), or nil when every item is valid.
func (a *TopicValueInput) Failure() *TopicError {
	if !a.failed {
		return nil
	}
	if a.alias {
		return TopicAliasError(a.failPos, a.failKey)
	}
	return TopicValueError(a.failPos, a.failRule)
}

// Items returns the retained items, byte for byte, in order, when the call
// is within both limits. Over either limit it returns nil: the bytes were not
// kept. The slice and its items belong to the accumulator.
func (a *TopicValueInput) Items() [][]byte {
	if a.over || a.OverItemLimit() {
		return nil
	}
	return a.items
}

const maxInt64 = int64(^uint64(0) >> 1)

// utf8Stream validates UTF-8 across chunk boundaries: it holds at most the
// three bytes of a rune cut by a chunk end.
type utf8Stream struct {
	carry []byte
	bad   bool
}

// write feeds the next chunk.
func (v *utf8Stream) write(p []byte) {
	if v.bad || len(p) == 0 {
		return
	}
	// Complete a rune cut by the previous chunk, a byte at a time. An
	// invalid prefix counts as a full rune, so it is decided at once.
	for len(v.carry) > 0 && len(p) > 0 {
		v.carry = append(v.carry, p[0])
		p = p[1:]
		if utf8.FullRune(v.carry) {
			if r, size := utf8.DecodeRune(v.carry); r == utf8.RuneError && size <= 1 || size != len(v.carry) {
				v.bad = true
				return
			}
			v.carry = v.carry[:0]
		}
	}
	if len(p) == 0 {
		return
	}
	// Hold back a trailing, possibly incomplete rune: its start byte is
	// among the last three bytes.
	cut := len(p)
	for j := len(p) - 1; j >= 0 && j >= len(p)-3; j-- {
		if p[j]&0xC0 == 0x80 {
			continue // a continuation byte: look further back
		}
		if !utf8.FullRune(p[j:]) {
			cut = j
		}
		break
	}
	if !utf8.Valid(p[:cut]) {
		v.bad = true
		return
	}
	v.carry = append(v.carry[:0], p[cut:]...)
}

// valid reports that everything fed so far, ended here, is valid UTF-8.
func (v *utf8Stream) valid() bool { return !v.bad && len(v.carry) == 0 }
