package core_test

// Scope: the value-input accumulator (core.TopicValueInput; SR-5.1, SR-4.5,
// SR-3.4, SR-7.2, SR-14.1, SR-14.2, Resolution 30), the one place a call's
// value facts are computed for both surfaces: the CLI feeds chunks, the MCP
// handler whole items, and the facts must be identical for the same bytes.
//
//   - TestTopicsInput_ChunkSplitsGiveTheSameFacts: every value-rule
//     refusal and valid item (multi-byte runes included), fed whole, a byte
//     at a time and split at every offset, gives the same count, total,
//     retained items and lowest-position failure; a rune cut by a chunk end
//     is judged whole, and never carries into the next item.
//   - TestTopicsInput_RetentionAndTheLimit: exact bytes kept (no trimming,
//     an empty item kept as an item, a reused chunk copied), the limit's
//     boundary, the true total past it with duplicates counted, nothing
//     retained past it.
//   - TestTopicsInput_ItemsPastTheLimitAreStillChecked: tier 5 outranks tier
//     7, so an empty or invalid item past the limit is reported at its
//     position, and the lowest position wins whether or not it was retained.
//
// The saturating total and the bounded-memory state are unexported and are
// pinned in topics_input_internal_test.go. Items come from testkit; no
// value, size or limit literal is spelled here.

import (
	"bytes"
	"slices"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/topickey"
	"github.com/gabemahoney/recall/testkit"
)

// factsTIN is everything the accumulator knows after a feed.
type factsTIN struct {
	count, total    int64
	over, overItems bool
	items           [][]byte
	failure         string // the error text, "" when none
}

func factsOfTIN(a *core.TopicValueInput) factsTIN {
	f := factsTIN{count: a.Count(), total: a.Total(), over: a.OverLimit(), overItems: a.OverItemLimit(), items: a.Items()}
	if err := a.Failure(); err != nil {
		f.failure = err.Text()
	}
	return f
}

func (f factsTIN) equal(o factsTIN) bool {
	return f.count == o.count && f.total == o.total && f.over == o.over && f.overItems == o.overItems && f.failure == o.failure &&
		len(f.items) == len(o.items) && slices.EqualFunc(f.items, o.items, bytes.Equal)
}

// feedTIN feeds items, each through split (the chunks of one item).
func feedTIN(items [][]byte, split func(item []byte) [][]byte) *core.TopicValueInput {
	a := &core.TopicValueInput{}
	for _, it := range items {
		a.BeginItem()
		for _, c := range split(it) {
			a.Write(c)
		}
		a.EndItem()
	}
	return a
}

func wholeTIN(item []byte) [][]byte { return [][]byte{item} }

func bytewiseTIN(item []byte) [][]byte {
	out := make([][]byte, len(item))
	for i := range item {
		out[i] = item[i : i+1]
	}
	return out
}

func splitAtTIN(k int) func([]byte) [][]byte {
	return func(item []byte) [][]byte {
		if k > len(item) {
			k = len(item)
		}
		return [][]byte{item[:k], item[k:]}
	}
}

// multiByteTIN is a valid value of runes of every encoded length, built
// from code points so no literal holds a byte.
func multiByteTIN() []byte {
	var b []byte
	for _, r := range []rune{'a', 0xE9, 0x20AC, 0x1F600} {
		b = append(b, string(r)...)
	}
	return b
}

// TestTopicsInput_ChunkSplitsGiveTheSameFacts: see the file comment.
func TestTopicsInput_ChunkSplitsGiveTheSameFacts(t *testing.T) {
	type feed struct {
		name  string
		items [][]byte
		fail  *core.TopicError // the failure the facts must name, nil for none
	}
	feeds := []feed{
		{"valid items", testkit.TopicAddBytes(testkit.TopicAddValueFirst, testkit.TopicAddValueSecond), nil},
		{"valid multi-byte runes", [][]byte{multiByteTIN(), multiByteTIN()}, nil},
	}
	for _, c := range testkit.TopicAddValueRefusals() {
		feeds = append(feeds, feed{"refusal: " + c.Name, c.Items, core.TopicValueError(c.Pos, c.Rule)})
	}
	for _, f := range feeds {
		t.Run(f.name, func(t *testing.T) {
			want := factsOfTIN(feedTIN(f.items, wholeTIN))
			if (f.fail == nil) != (want.failure == "") || (f.fail != nil && want.failure != f.fail.Text()) {
				t.Fatalf("whole items: failure %q, want %v", want.failure, f.fail)
			}
			if want.count != int64(len(f.items)) {
				t.Errorf("count %d, want %d", want.count, len(f.items))
			}
			if got := factsOfTIN(feedTIN(f.items, bytewiseTIN)); !got.equal(want) {
				t.Errorf("byte at a time: %+v, want %+v", got, want)
			}
			longest := 0
			for _, it := range f.items {
				longest = max(longest, len(it))
			}
			for k := 0; k <= longest; k++ {
				if got := factsOfTIN(feedTIN(f.items, splitAtTIN(k))); !got.equal(want) {
					t.Errorf("split at %d: %+v, want %+v", k, got, want)
				}
			}
		})
	}

	t.Run("a cut rune never carries into the next item", func(t *testing.T) {
		whole := multiByteTIN()
		cut, rest := whole[:len(whole)-1], whole[len(whole)-1:]
		// The first item ends inside a rune; the second begins with the
		// continuation that would complete it, were the carry kept.
		a := feedTIN([][]byte{cut, rest}, wholeTIN)
		if got, want := a.Failure(), core.TopicValueError(0, core.TopicValueInvalidUTF8); got == nil || !got.Is(want) {
			t.Errorf("failure %v, want %v at the first item", got, want)
		}
		// The same two halves as one item are valid.
		b := &core.TopicValueInput{}
		b.BeginItem()
		b.Write(cut)
		b.Write(rest)
		b.EndItem()
		if got := b.Failure(); got != nil {
			t.Errorf("one item split inside a rune: failure %v, want none", got)
		}
		if got := b.Items(); len(got) != 1 || !bytes.Equal(got[0], whole) {
			t.Errorf("one item split inside a rune: items %q, want the whole bytes", got)
		}
	})
}

// TestTopicsInput_RetentionAndTheLimit: see the file comment.
func TestTopicsInput_RetentionAndTheLimit(t *testing.T) {
	t.Run("bytes are taken exactly", func(t *testing.T) {
		padded := []byte("  " + testkit.TopicAddValueFirst + "\t\n")
		items := [][]byte{padded, multiByteTIN(), []byte(testkit.TopicAddValueFirst), []byte(testkit.TopicAddValueFirst)}
		a := feedTIN(items, wholeTIN)
		if got := a.Items(); len(got) != len(items) {
			t.Fatalf("%d items retained, want %d (duplicates kept)", len(got), len(items))
		} else {
			for i := range items {
				if !bytes.Equal(got[i], items[i]) {
					t.Errorf("item %d = %q, want %q exactly", i, got[i], items[i])
				}
			}
		}
		if a.Failure() != nil || a.OverLimit() {
			t.Errorf("failure %v, over %v, want valid within the limit", a.Failure(), a.OverLimit())
		}
		var sum int64
		for _, it := range items {
			sum += int64(len(it))
		}
		if a.Total() != sum || a.Count() != int64(len(items)) {
			t.Errorf("total %d count %d, want %d and %d", a.Total(), a.Count(), sum, len(items))
		}
	})

	t.Run("an empty item is an item", func(t *testing.T) {
		a := feedTIN([][]byte{{}, []byte(testkit.TopicAddValueFirst)}, wholeTIN)
		if a.Count() != 2 || len(a.Items()) != 2 || len(a.Items()[0]) != 0 || a.Total() != int64(len(testkit.TopicAddValueFirst)) {
			t.Errorf("count %d, items %q, total %d, want an empty item kept in place and counted", a.Count(), a.Items(), a.Total())
		}
		if got, want := a.Failure(), core.TopicValueError(0, core.TopicValueEmpty); got == nil || !got.Is(want) {
			t.Errorf("failure %v, want %v", got, want)
		}
	})

	t.Run("a reused chunk is copied", func(t *testing.T) {
		buf := []byte(testkit.TopicAddValueFirst)
		a := &core.TopicValueInput{}
		a.BeginItem()
		a.Write(buf)
		a.EndItem()
		for i := range buf {
			buf[i] = 'z'
		}
		if got := a.Items(); len(got) != 1 || string(got[0]) != testkit.TopicAddValueFirst {
			t.Errorf("items %q after the caller reused the chunk, want the bytes as fed", got)
		}
	})

	t.Run("a write with no open item begins one, an open item is ended by the next", func(t *testing.T) {
		a := &core.TopicValueInput{}
		a.Write([]byte(testkit.TopicAddValueFirst))
		a.BeginItem() // ends the implicit one
		a.Write([]byte(testkit.TopicAddValueSecond))
		a.EndItem()
		a.EndItem() // nothing open: no effect
		if a.Count() != 2 || len(a.Items()) != 2 {
			t.Errorf("count %d, items %d, want 2 and 2", a.Count(), len(a.Items()))
		}
	})

	t.Run("the limit's boundary", func(t *testing.T) {
		const parts = 8
		atLimit := testkit.TopicAddSplitBytes(core.TopicPerCallLimit, parts)
		a := feedTIN(atLimit, wholeTIN)
		if a.OverLimit() || a.Total() != core.TopicPerCallLimit || len(a.Items()) != parts {
			t.Errorf("at the limit: over %v, total %d, items %d; want not over, the limit, %d", a.OverLimit(), a.Total(), len(a.Items()), parts)
		}
		b := feedTIN(append(atLimit, testkit.TopicAddSplitBytes(1, 1)...), wholeTIN)
		if !b.OverLimit() || b.Total() != core.TopicPerCallLimit+1 || b.Items() != nil || b.Count() != parts+1 {
			t.Errorf("one byte over: over %v, total %d, items %v, count %d; want over, limit+1, none, %d", b.OverLimit(), b.Total(), b.Items(), b.Count(), parts+1)
		}
	})

	t.Run("the true total past the limit counts duplicates", func(t *testing.T) {
		const parts, times = 16, 80
		a := feedTIN(testkit.TopicAddRepeated(core.TopicPerCallLimit/parts, times), wholeTIN)
		if want := int64(times * (core.TopicPerCallLimit / parts)); !a.OverLimit() || a.Total() != want || a.Count() != times || a.Items() != nil {
			t.Errorf("over %v, total %d, count %d, items %v; want over, %d, %d, none", a.OverLimit(), a.Total(), a.Count(), a.Items(), want, times)
		}
		if a.Failure() != nil {
			t.Errorf("failure %v, want none for valid items past the limit", a.Failure())
		}
	})

	t.Run("one item crossing the limit in chunks", func(t *testing.T) {
		a := &core.TopicValueInput{}
		a.BeginItem()
		for _, c := range testkit.TopicAddSplitBytes(core.TopicPerCallLimit+7, 4) {
			a.Write(c)
		}
		a.EndItem()
		if !a.OverLimit() || a.Total() != core.TopicPerCallLimit+7 || a.Count() != 1 || a.Items() != nil || a.Failure() != nil {
			t.Errorf("over %v, total %d, count %d, items %v, failure %v", a.OverLimit(), a.Total(), a.Count(), a.Items(), a.Failure())
		}
	})
}

// TestTopicsInput_ItemsPastTheLimitAreStillChecked: see the file comment.
func TestTopicsInput_ItemsPastTheLimitAreStillChecked(t *testing.T) {
	const parts = 8
	full := testkit.TopicAddSplitBytes(core.TopicPerCallLimit, parts)
	valid := []byte(testkit.TopicAddValueFirst)
	for _, c := range testkit.TopicAddValueRefusals() {
		// The refusal's items follow a full call: every one of them is past
		// the limit, and its position shifts by the items before it.
		items := append(slices.Clone(full), valid)
		items = append(items, c.Items...)
		want := core.TopicValueError(c.Pos+parts+1, c.Rule)
		for name, split := range map[string]func([]byte) [][]byte{"whole": wholeTIN, "bytewise": bytewiseTIN} {
			t.Run(c.Name+"/"+name, func(t *testing.T) {
				a := feedTIN(items, split)
				if !a.OverLimit() || a.Items() != nil {
					t.Fatalf("premise: over %v, items %v; want over and none retained", a.OverLimit(), a.Items())
				}
				if got := a.Failure(); got == nil || !got.Is(want) {
					t.Errorf("failure %v, want %v", got, want)
				}
			})
		}
	}

	t.Run("the lowest position wins, retained or not", func(t *testing.T) {
		// An invalid item inside the limit, then an empty one past it.
		a := feedTIN(append(append([][]byte{[]byte("a\x00b")}, full...), []byte{}), wholeTIN)
		if got, want := a.Failure(), core.TopicValueError(0, core.TopicValueHasNUL); !a.OverLimit() || got == nil || !got.Is(want) {
			t.Errorf("over %v, failure %v, want %v", a.OverLimit(), got, want)
		}
		// Two failures past the limit: the first.
		b := feedTIN(append(slices.Clone(full), []byte{}, []byte("\xff")), wholeTIN)
		if got, want := b.Failure(), core.TopicValueError(parts, core.TopicValueEmpty); got == nil || !got.Is(want) {
			t.Errorf("failure %v, want %v", got, want)
		}
	})

	t.Run("a cut rune past the limit is judged whole", func(t *testing.T) {
		whole := multiByteTIN()
		a := feedTIN(append(slices.Clone(full), whole), splitAtTIN(len(whole)-1))
		if !a.OverLimit() || a.Failure() != nil {
			t.Errorf("over %v, failure %v, want a valid rune cut by a chunk end past the limit to pass", a.OverLimit(), a.Failure())
		}
	})
}

// Count and bytes are independent facts; retention stops at either boundary,
// while the lowest invalid item after the boundary is still reported.
func TestTopicsInput_SuppliedItemLimit(t *testing.T) {
	c := testkit.TopicAddCallLimitCases()
	for _, alias := range []bool{false, true} {
		for _, split := range []func([]byte) [][]byte{wholeTIN, bytewiseTIN} {
			a := &core.TopicValueInput{}
			if alias {
				a = core.NewTopicAliasInput()
			}
			for _, it := range c.ItemRepeatedAt {
				a.BeginItem()
				for _, chunk := range split(it) {
					a.Write(chunk)
				}
				a.EndItem()
			}
			if a.OverItemLimit() || a.OverLimit() || len(a.Items()) != core.TopicPerCallItemLimit {
				t.Fatal("exact item boundary was not retained")
			}
			a.BeginItem()
			a.Write([]byte(testkit.TopicAddValueSecond))
			a.EndItem()
			if !a.OverItemLimit() || a.OverLimit() || a.Items() != nil || a.Count() != core.TopicPerCallItemLimit+1 {
				t.Fatal("count overflow did not discard input independently of bytes")
			}
			a.BeginItem()
			a.Write([]byte{0xff})
			a.EndItem()
			if a.Failure() == nil {
				t.Fatal("validation stopped after count overflow")
			}
			if alias {
				if want := core.TopicAliasError(core.TopicPerCallItemLimit+1, topickey.RuleInvalidUTF8); a.Failure().Error() != want.Error() {
					t.Fatalf("%v, want %v", a.Failure(), want)
				}
			} else {
				if want := core.TopicValueError(core.TopicPerCallItemLimit+1, core.TopicValueInvalidUTF8); !a.Failure().Is(want) {
					t.Fatalf("%v, want %v", a.Failure(), want)
				}
			}
		}
	}
}
